/*
 * Copyright 1999-2026 Alibaba Group Holding Ltd.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.alibaba.nacos.k8s.sync;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.alibaba.nacos.api.common.Constants;
import com.alibaba.nacos.api.exception.NacosException;
import com.alibaba.nacos.api.naming.pojo.Instance;
import com.alibaba.nacos.naming.core.InstanceOperator;
import com.alibaba.nacos.naming.core.ServiceOperator;
import com.alibaba.nacos.naming.core.v2.ServiceManager;
import io.kubernetes.client.custom.IntOrString;
import io.kubernetes.client.informer.cache.Cache;
import io.kubernetes.client.informer.cache.Lister;
import io.kubernetes.client.openapi.models.V1EndpointAddress;
import io.kubernetes.client.openapi.models.V1EndpointSubset;
import io.kubernetes.client.openapi.models.V1Endpoints;
import io.kubernetes.client.openapi.models.V1ObjectMeta;
import io.kubernetes.client.openapi.models.V1Service;
import io.kubernetes.client.openapi.models.V1ServicePort;
import io.kubernetes.client.openapi.models.V1ServiceSpec;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.List;

import static com.alibaba.nacos.k8s.sync.K8sServiceReconciler.createInstance;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.ignoreStubs;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;

/**
 * Verify instance changes directly and exercise event replay and failures through both handlers.
 */
@ExtendWith(MockitoExtension.class)
class K8sServiceReconcilerTest {
    
    private static final String NAMESPACE = "test-sync";
    
    private static final String NAME = "orders";
    
    private static final String IP = "10.0.0.1";
    
    private final Cache<V1Service> services = new Cache<>();
    
    private final Cache<V1Endpoints> endpointCache = new Cache<>();
    
    @Mock
    private InstanceOperator operator;
    
    @Mock
    private ServiceOperator serviceOperator;
    
    @Mock
    private MockedStatic<ServiceManager> serviceManager;
    
    @Captor
    private ArgumentCaptor<Instance> registered;
    
    private K8sServiceReconciler reconciler;
    
    private K8sServiceEventHandler serviceHandler;
    
    private K8sEndpointsEventHandler endpointHandler;
    
    @BeforeEach
    void setUp() {
        serviceManager.when(ServiceManager::getInstance).thenReturn(mock(ServiceManager.class));
        reconciler =
            new K8sServiceReconciler(operator, serviceOperator, new Lister<>(endpointCache));
        serviceHandler = new K8sServiceEventHandler(reconciler);
        endpointHandler = new K8sEndpointsEventHandler(new Lister<>(services), reconciler);
    }
    
    @Test
    void testReplaceTargetPortOnSameIp() throws Exception {
        Instance old = createInstance(IP, 8080, NAME, 80);
        givenInstances(old);
        
        reconciler.reconcileService(NAMESPACE, NAME, List.of(port(80, 9090)));
        
        InOrder order = inOrder(operator);
        order.verify(operator).registerInstance(eq(NAMESPACE), eq(Constants.DEFAULT_GROUP),
            eq(NAME), registered.capture());
        assertRegistration(IP, 9090, 80);
        order.verify(operator).removeInstance(NAMESPACE, Constants.DEFAULT_GROUP, NAME, old);
        verifyNoMoreInteractions(ignoreStubs(operator));
    }
    
    @Test
    void testFailedReplacementKeepsOldPort() throws Exception {
        givenInstances(createInstance(IP, 8080, NAME, 80));
        doThrow(new NacosException(NacosException.SERVER_ERROR, "Registration failed"))
            .when(operator).registerInstance(eq(NAMESPACE), eq(Constants.DEFAULT_GROUP),
                eq(NAME), any(Instance.class));
        
        serviceHandler.onUpdate(service(port(80, 8080)), service(port(80, 9090)));
        
        verifyOnlyRegistration(IP, 9090, 80);
    }
    
    @Test
    void testReorderedPortsDoNotTriggerWrites() throws Exception {
        givenInstances(createInstance(IP, 8080, NAME, 80),
            createInstance(IP, 8443, NAME, 443));
        
        reconciler.reconcileService(NAMESPACE, NAME, List.of(port(443, 8443), port(80, 8080)));
        
        verify(operator).listAllInstances(NAMESPACE, NAME);
        verifyNoMoreInteractions(ignoreStubs(operator));
    }
    
    @Test
    void testServicePortChangeOnlyUpdatesAffectedInstance() throws Exception {
        Instance old = createInstance(IP, 8080, NAME, 80);
        givenInstances(old, createInstance(IP, 8443, NAME, 443));
        
        reconciler.reconcileService(NAMESPACE, NAME, List.of(port(81, 8080), port(443, 8443)));
        
        verifyOnlyRegistration(IP, 8080, 81);
        assertEquals("80", old.getMetadata().get("servicePort"));
    }
    
    @Test
    void testAnnotationOnlyServiceUpdateDoesNotWrite() throws Exception {
        givenInstances(createInstance(IP, 8080, NAME, 80));
        V1Service previous = service(port(80, 8080));
        V1Service current = service(port(80, 8080));
        current.getMetadata().putAnnotationsItem("revision", "2");
        
        serviceHandler.onUpdate(previous, current);
        
        verify(operator).listAllInstances(NAMESPACE, NAME);
        verifyNoMoreInteractions(ignoreStubs(operator));
    }
    
    @ParameterizedTest
    @CsvSource({"80, 81", "81, 80"})
    void testSharedTargetPortUsesLastServicePortOnAddAndReplay(int first, int last)
        throws Exception {
        givenInstances();
        V1Service current = service(port(first, 8080), port(last, 8080));
        
        verifyRegistrationAndReplay(() -> serviceHandler.onAdd(current), 8080, last);
    }
    
    @Test
    void testReplayRepairsMissingServicePortMetadata() throws Exception {
        Instance old = createInstance(IP, 8080, NAME, 80);
        old.setMetadata(null);
        givenInstances(old);
        V1Service service = service(port(80, 8080));
        
        verifyRegistrationAndReplay(() -> serviceHandler.onUpdate(service, service),
            8080, 80);
    }
    
    @Test
    void testAddingPortOnExistingIpOnlyRegistersNewPort() throws Exception {
        givenInstances(createInstance(IP, 8443, NAME, 443));
        
        serviceHandler.onUpdate(service(port(443, 8443)),
            service(port(443, 8443), port(80, 8080)));
        
        verifyOnlyRegistration(IP, 8080, 80);
    }
    
    @Test
    void testRemovingPortOnExistingIpOnlyRemovesObsoletePort() throws Exception {
        Instance obsolete = createInstance(IP, 8443, NAME, 443);
        givenInstances(createInstance(IP, 8080, NAME, 80), obsolete);
        
        reconciler.reconcileService(NAMESPACE, NAME, List.of(port(80, 8080)));
        
        verify(operator).removeInstance(NAMESPACE, Constants.DEFAULT_GROUP, NAME, obsolete);
        verifyNoMoreInteractions(ignoreStubs(operator));
    }
    
    @Test
    void testEndpointUpdateKeepsUnchangedIpOnSamePort() throws Exception {
        Instance unchanged = createInstance(IP, 8080, NAME, 80);
        Instance obsolete = createInstance("10.0.0.2", 8080, NAME, 80);
        givenInstances(unchanged, obsolete);
        givenService(port(80, 8080));
        V1Endpoints previous = endpoints(IP, "10.0.0.2");
        V1Endpoints current = endpoints(IP, "10.0.0.3");
        endpointCache.update(current);
        
        endpointHandler.onUpdate(previous, current);
        
        verify(operator).registerInstance(eq(NAMESPACE), eq(Constants.DEFAULT_GROUP),
            eq(NAME), registered.capture());
        assertRegistration("10.0.0.3", 8080, 80);
        verify(operator).removeInstance(NAMESPACE, Constants.DEFAULT_GROUP, NAME, obsolete);
        verifyNoMoreInteractions(ignoreStubs(operator));
        
        doReturn(List.of(unchanged, registered.getValue())).when(operator)
            .listAllInstances(NAMESPACE, NAME);
        endpointHandler.onUpdate(previous, current);
        verify(operator, times(2)).listAllInstances(NAMESPACE, NAME);
        verifyNoMoreInteractions(ignoreStubs(operator));
    }
    
    @Test
    void testEndpointUpdateKeepsOldPortWhenReplacementFails() throws Exception {
        givenInstances(createInstance(IP, 8080, NAME, 80),
            createInstance(IP, 8443, NAME, 443));
        givenService(port(80, 9090), port(443, 8443));
        doThrow(new NacosException(NacosException.SERVER_ERROR, "Registration failed"))
            .when(operator).registerInstance(eq(NAMESPACE), eq(Constants.DEFAULT_GROUP),
                eq(NAME), any(Instance.class));
        
        V1Endpoints current = endpoints(IP);
        endpointHandler.onUpdate(current, current);
        
        verifyOnlyRegistration(IP, 9090, 80);
    }
    
    @Test
    void testServiceAddDefaultsMissingTargetPortToServicePort() throws Exception {
        givenInstances();
        
        serviceHandler.onAdd(service(new V1ServicePort().port(80)));
        
        verifyOnlyRegistration(IP, 80, 80);
    }
    
    @Test
    void testEndpointAddRegistersNumericTargetPortOnlyOnceOnReplay() throws Exception {
        givenService(port(80, 8080));
        givenInstances();
        V1Endpoints current = endpoints(IP);
        
        verifyRegistrationAndReplay(() -> endpointHandler.onAdd(current), 8080, 80);
    }
    
    @Test
    void testEndpointAddSkipsAlreadyRegisteredInstance() throws Exception {
        givenService(port(80, 8080));
        givenInstances(createInstance(IP, 8080, NAME, 80));
        
        endpointHandler.onAdd(endpoints(IP));
        
        verify(operator).listAllInstances(NAMESPACE, NAME);
        verifyNoMoreInteractions(ignoreStubs(operator));
    }
    
    @Test
    void testEndpointAddSkipsNamedTargetAndRegistersNextPort() throws Exception {
        V1ServicePort named = new V1ServicePort().port(443).targetPort(new IntOrString("https"));
        givenService(named, port(80, 8080));
        givenInstances();
        
        endpointHandler.onAdd(endpoints(IP));
        
        verifyOnlyRegistration(IP, 8080, 80);
    }
    
    @Test
    void testEndpointAddDefaultsMissingTargetPortAndUpdateDoesNotRegisterAgain() throws Exception {
        givenService(new V1ServicePort().port(80));
        givenInstances();
        V1Endpoints current = endpoints(IP);
        
        endpointHandler.onAdd(current);
        
        verifyOnlyRegistration(IP, 80, 80);
        
        givenInstances(registered.getValue());
        endpointHandler.onUpdate(current, current);
        verify(operator, times(2)).listAllInstances(NAMESPACE, NAME);
        verifyNoMoreInteractions(ignoreStubs(operator));
    }
    
    @Test
    void testNamedTargetIsSkippedWhenAddingNumericPort() throws Exception {
        V1ServicePort named = new V1ServicePort().port(443).targetPort(new IntOrString("https"));
        givenInstances();
        
        serviceHandler.onUpdate(service(named), service(named, port(80, 8080)));
        
        verifyOnlyRegistration(IP, 8080, 80);
    }
    
    @Test
    void testServiceDeleteRemovesInstancesBeforeDeletingService() throws Exception {
        Instance first = createInstance(IP, 8080, NAME, 80);
        Instance second = createInstance(IP, 8443, NAME, 443);
        doReturn(List.of(first, second)).when(operator).listAllInstances(NAMESPACE, NAME);
        
        serviceHandler.onDelete(new V1Service().metadata(metadata()), false);
        
        InOrder order = inOrder(operator, serviceOperator);
        order.verify(operator).removeInstance(NAMESPACE, Constants.DEFAULT_GROUP, NAME, first);
        order.verify(operator).removeInstance(NAMESPACE, Constants.DEFAULT_GROUP, NAME, second);
        order.verify(serviceOperator).delete(NAMESPACE, NAME);
        verifyNoMoreInteractions(ignoreStubs(operator, serviceOperator));
    }
    
    @Test
    void testEndpointDeleteOnlyRemovesAddressesFromEvent() throws Exception {
        Instance first = createInstance(IP, 8080, NAME, 80);
        Instance second = createInstance(IP, 8443, NAME, 443);
        Instance retained = createInstance("10.0.0.2", 8080, NAME, 80);
        doReturn(List.of(first, second, retained), List.of(retained)).when(operator)
            .listAllInstances(NAMESPACE, NAME);
        V1Endpoints deleted = endpoints(IP);
        
        endpointHandler.onDelete(deleted, false);
        endpointHandler.onDelete(deleted, true);
        
        verify(operator, times(2)).listAllInstances(NAMESPACE, NAME);
        verify(operator).removeInstance(NAMESPACE, Constants.DEFAULT_GROUP, NAME, first);
        verify(operator).removeInstance(NAMESPACE, Constants.DEFAULT_GROUP, NAME, second);
        verifyNoMoreInteractions(ignoreStubs(operator));
        verifyNoInteractions(serviceOperator);
    }
    
    @Test
    void testEndpointUpdateUsesCurrentAddressesFromCache() throws Exception {
        givenService(port(80, 8080));
        givenInstances();
        
        endpointHandler.onUpdate(endpoints("10.0.0.2"), endpoints("10.0.0.3"));
        
        verifyOnlyRegistration(IP, 8080, 80);
    }
    
    @Test
    void testServiceSyncResumesAfterEndpointsCacheMiss() throws Exception {
        Instance old = createInstance(IP, 8080, NAME, 80);
        doReturn(List.of(old)).when(operator).listAllInstances(NAMESPACE, NAME);
        V1Service current = service(port(81, 8080));
        
        assertSkipped(() -> serviceHandler.onAdd(current), "not found");
        
        verify(ServiceManager.getInstance()).getSingleton(any());
        verify(operator).listAllInstances(NAMESPACE, NAME);
        verifyNoMoreInteractions(operator, serviceOperator);
        
        endpointCache.add(endpoints(IP));
        serviceHandler.onUpdate(current, current);
        verifyOnlyRegistration(IP, 8080, 81);
    }
    
    @Test
    void testNullServicePortsPreserveInstancesUntilNextUpdate() throws Exception {
        givenInstances(createInstance(IP, 8080, NAME, 80));
        V1Service incomplete = service();
        incomplete.getSpec().setPorts(null);
        
        assertSkipped(() -> serviceHandler.onAdd(incomplete), "Service.spec.ports");
        
        verify(ServiceManager.getInstance()).getSingleton(any());
        verify(operator).listAllInstances(NAMESPACE, NAME);
        verifyNoMoreInteractions(operator, serviceOperator);
        
        serviceHandler.onUpdate(incomplete, service(port(81, 8080)));
        verifyOnlyRegistration(IP, 8080, 81);
    }
    
    @Test
    void testEmptyServicePortsRemoveObsoleteInstances() throws Exception {
        Instance old = createInstance(IP, 8080, NAME, 80);
        givenInstances(old);
        
        serviceHandler.onUpdate(service(port(80, 8080)), service());
        
        verify(operator).removeInstance(NAMESPACE, Constants.DEFAULT_GROUP, NAME, old);
        verifyNoMoreInteractions(ignoreStubs(operator, serviceOperator));
    }
    
    @Test
    void testNullSubsetsPreserveExistingInstances() throws Exception {
        givenService(port(80, 8080));
        givenInstances(createInstance(IP, 8080, NAME, 80));
        V1Endpoints current = new V1Endpoints().metadata(metadata()).subsets(null);
        endpointCache.update(current);
        
        assertSkipped(() -> endpointHandler.onUpdate(endpoints(IP), current), "subsets");
        
        verify(operator).listAllInstances(NAMESPACE, NAME);
        verifyNoMoreInteractions(operator, serviceOperator);
    }
    
    @Test
    void testNullAddressesDiscardAllSubsetsOnSyncAndDelete() throws Exception {
        givenService(port(80, 8080));
        givenInstances(createInstance(IP, 8080, NAME, 80));
        V1Endpoints partial = endpoints(IP, "10.0.0.2")
            .addSubsetsItem(new V1EndpointSubset().addresses(null));
        endpointCache.update(partial);
        
        assertSkipped(() -> endpointHandler.onAdd(partial), "addresses");
        assertSkipped(() -> endpointHandler.onDelete(partial, false), "addresses");
        
        verify(operator).listAllInstances(NAMESPACE, NAME);
        verifyNoMoreInteractions(operator, serviceOperator);
    }
    
    @ParameterizedTest
    @MethodSource("emptyEndpoints")
    void testEmptySubsetsOrAddressesRemoveObsoleteInstances(V1Endpoints current) throws Exception {
        Instance old = createInstance(IP, 8080, NAME, 80);
        givenInstances(old);
        endpointCache.update(current.metadata(metadata()));
        
        reconciler.reconcileService(NAMESPACE, NAME, List.of(port(80, 8080)));
        
        verify(operator).removeInstance(NAMESPACE, Constants.DEFAULT_GROUP, NAME, old);
        verifyNoMoreInteractions(ignoreStubs(operator, serviceOperator));
    }
    
    private static List<V1Endpoints> emptyEndpoints() {
        return List.of(new V1Endpoints().subsets(List.of()),
            new V1Endpoints().addSubsetsItem(new V1EndpointSubset().addresses(List.of())));
    }
    
    @Test
    void testReconcileOnlyUsesEndpointsInServiceNamespace() throws Exception {
        givenInstances();
        endpointCache.add(endpoints("10.0.0.2").metadata(metadata().namespace("other")));
        
        reconciler.reconcileService(NAMESPACE, NAME, List.of(port(80, 8080)));
        
        verifyOnlyRegistration(IP, 8080, 80);
    }
    
    @Test
    void testFailedInstanceRemovalDoesNotDeleteService() throws Exception {
        Instance old = createInstance(IP, 8080, NAME, 80);
        doReturn(List.of(old)).when(operator).listAllInstances(NAMESPACE, NAME);
        doThrow(new NacosException(NacosException.SERVER_ERROR, "Removal failed")).when(operator)
            .removeInstance(NAMESPACE, Constants.DEFAULT_GROUP, NAME, old);
        
        serviceHandler.onDelete(new V1Service().metadata(metadata()), false);
        
        verify(operator).removeInstance(NAMESPACE, Constants.DEFAULT_GROUP, NAME, old);
        verifyNoInteractions(serviceOperator);
    }
    
    private void givenService(V1ServicePort... ports) {
        services.add(service(ports));
    }
    
    private void assertSkipped(Runnable event, String reason) {
        Logger logger = (Logger) Loggers.MAIN;
        ListAppender<ILoggingEvent> logs = new ListAppender<>();
        logs.start();
        logger.addAppender(logs);
        try {
            event.run();
            assertEquals(1, logs.list.size());
            ILoggingEvent warning = logs.list.get(0);
            assertEquals(Level.WARN, warning.getLevel());
            String message = warning.getFormattedMessage();
            assertTrue(message.contains(NAMESPACE));
            assertTrue(message.contains(NAME));
            assertTrue(message.contains(reason));
        } finally {
            logger.detachAppender(logs);
            logs.stop();
        }
    }
    
    private void verifyRegistrationAndReplay(Runnable event, int targetPort, int servicePort)
        throws NacosException {
        event.run();
        verifyOnlyRegistration(IP, targetPort, servicePort);
        
        givenInstances(registered.getValue());
        event.run();
        verify(operator, times(2)).listAllInstances(NAMESPACE, NAME);
        verifyNoMoreInteractions(ignoreStubs(operator));
    }
    
    private void verifyOnlyRegistration(String ip, int targetPort, int servicePort)
        throws NacosException {
        verify(operator).registerInstance(eq(NAMESPACE), eq(Constants.DEFAULT_GROUP),
            eq(NAME), registered.capture());
        assertRegistration(ip, targetPort, servicePort);
        verifyNoMoreInteractions(ignoreStubs(operator));
    }
    
    private void givenInstances(Instance... instances) throws NacosException {
        endpointCache.add(endpoints(IP));
        doReturn(List.of(instances)).when(operator).listAllInstances(NAMESPACE, NAME);
    }
    
    private void assertRegistration(String ip, int targetPort, int servicePort) {
        Instance instance = registered.getValue();
        assertEquals(ip, instance.getIp());
        assertEquals(targetPort, instance.getPort());
        assertEquals(String.valueOf(servicePort), instance.getMetadata().get("servicePort"));
        assertEquals(NAME, instance.getClusterName());
        assertFalse(instance.isEphemeral());
    }
    
    private V1ObjectMeta metadata() {
        return new V1ObjectMeta().namespace(NAMESPACE).name(NAME);
    }
    
    private V1Service service(V1ServicePort... ports) {
        return new V1Service().metadata(metadata()).spec(new V1ServiceSpec().ports(List.of(ports)));
    }
    
    private V1ServicePort port(int port, int targetPort) {
        return new V1ServicePort().port(port).targetPort(new IntOrString(targetPort));
    }
    
    private V1Endpoints endpoints(String... ips) {
        V1EndpointSubset subset = new V1EndpointSubset();
        for (String ip : ips) {
            subset.addAddressesItem(new V1EndpointAddress().ip(ip));
        }
        return new V1Endpoints().metadata(metadata()).addSubsetsItem(subset);
    }
}
