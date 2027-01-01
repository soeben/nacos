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

import com.alibaba.nacos.api.common.Constants;
import com.alibaba.nacos.api.naming.pojo.Instance;
import com.alibaba.nacos.naming.core.InstanceOperatorClientImpl;
import com.alibaba.nacos.naming.core.ServiceOperatorV2Impl;
import com.alibaba.nacos.naming.core.v2.ServiceManager;
import io.kubernetes.client.custom.IntOrString;
import io.kubernetes.client.informer.ResourceEventHandler;
import io.kubernetes.client.informer.SharedIndexInformer;
import io.kubernetes.client.informer.SharedInformerFactory;
import io.kubernetes.client.informer.cache.Cache;
import io.kubernetes.client.openapi.ApiClient;
import io.kubernetes.client.openapi.models.V1EndpointAddress;
import io.kubernetes.client.openapi.models.V1EndpointSubset;
import io.kubernetes.client.openapi.models.V1Endpoints;
import io.kubernetes.client.openapi.models.V1EndpointsList;
import io.kubernetes.client.openapi.models.V1ObjectMeta;
import io.kubernetes.client.openapi.models.V1Service;
import io.kubernetes.client.openapi.models.V1ServiceList;
import io.kubernetes.client.openapi.models.V1ServicePort;
import io.kubernetes.client.openapi.models.V1ServiceSpec;
import io.kubernetes.client.util.CallGenerator;
import io.kubernetes.client.util.CallGeneratorParams;
import io.kubernetes.client.util.ClientBuilder;
import okhttp3.HttpUrl;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.InOrder;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class K8sSyncServerTest {
    
    private static final String NAMESPACE = "test-sync";
    
    private static final String NAME = "orders";
    
    private static final String IP = "10.0.0.1";
    
    private final Cache<V1Service> services = new Cache<>();
    
    private final Cache<V1Endpoints> endpointCache = new Cache<>();
    
    @Mock
    private InstanceOperatorClientImpl operator;
    
    @Mock
    private ServiceOperatorV2Impl serviceOperator;
    
    @Mock
    private MockedStatic<ServiceManager> serviceManager;
    
    @Mock
    private SharedIndexInformer<V1Service> serviceInformer;
    
    @Mock
    private SharedIndexInformer<V1Endpoints> endpointInformer;
    
    @Mock
    private K8sSyncConfig config;
    
    @Spy
    @InjectMocks
    private K8sSyncServer server;
    
    @Captor
    private ArgumentCaptor<ResourceEventHandler<V1Service>> serviceHandler;
    
    @Captor
    private ArgumentCaptor<ResourceEventHandler<V1Endpoints>> endpointHandler;
    
    @Captor
    private ArgumentCaptor<Instance> registered;
    
    @Captor
    private ArgumentCaptor<CallGenerator> callGenerator;
    
    @Test
    void testDisabledSyncDoesNotStartInformers() throws IOException {
        server.start();
        
        verify(server, never()).startInformer();
    }
    
    @Test
    void testStartRegistersBothHandlersAndReplayedEventsShareState() throws Exception {
        serviceManager.when(ServiceManager::getInstance).thenReturn(mock(ServiceManager.class));
        final SharedInformerFactory factory = startInformers();
        InOrder order = inOrder(serviceInformer, endpointInformer);
        order.verify(serviceInformer).addEventHandler(serviceHandler.capture());
        order.verify(endpointInformer).addEventHandler(endpointHandler.capture());
        order.verify(serviceInformer).run();
        order.verify(serviceInformer).hasSynced();
        order.verify(endpointInformer).run();
        order.verify(endpointInformer).hasSynced();
        
        V1ServicePort servicePort = new V1ServicePort().port(80).targetPort(new IntOrString(8080));
        V1Service service = new V1Service()
            .metadata(new V1ObjectMeta().namespace(NAMESPACE).name(NAME))
            .spec(new V1ServiceSpec().addPortsItem(servicePort));
        V1Endpoints endpoints = new V1Endpoints()
            .metadata(new V1ObjectMeta().namespace(NAMESPACE).name(NAME))
            .addSubsetsItem(
                new V1EndpointSubset().addAddressesItem(new V1EndpointAddress().ip(IP)));
        services.add(service);
        endpointCache.add(endpoints);
        serviceHandler.getValue().onAdd(service);
        verify(operator).registerInstance(eq(NAMESPACE), eq(Constants.DEFAULT_GROUP),
            eq(NAME), registered.capture());
        assertEquals(IP, registered.getValue().getIp());
        assertEquals(8080, registered.getValue().getPort());
        
        doReturn(List.of(registered.getValue())).when(operator).listAllInstances(NAMESPACE, NAME);
        endpointHandler.getValue().onAdd(endpoints);
        
        verify(operator, times(2)).listAllInstances(NAMESPACE, NAME);
        verifyNoMoreInteractions(operator);
        
        serviceHandler.getValue().onDelete(service, false);
        verify(serviceOperator).delete(NAMESPACE, NAME);
        
        server.stop();
        verify(factory).stopAllRegisteredInformers();
    }
    
    @Test
    void testInformerRequestsPreserveListAndWatchParameters() throws Exception {
        SharedInformerFactory factory = startInformers();
        verify(factory).sharedIndexInformerFor(callGenerator.capture(), eq(V1Service.class),
            eq(V1ServiceList.class));
        assertRequests(callGenerator.getValue(), "/api/v1/services");
        verify(factory).sharedIndexInformerFor(callGenerator.capture(), eq(V1Endpoints.class),
            eq(V1EndpointsList.class));
        assertRequests(callGenerator.getValue(), "/api/v1/endpoints");
    }
    
    private void assertRequests(CallGenerator generator, String path) throws Exception {
        for (boolean watch : List.of(false, true)) {
            CallGeneratorParams params = new CallGeneratorParams(watch, "123", 60);
            HttpUrl url = generator.generate(params).request().url();
            assertEquals("kubernetes.example.test", url.host());
            assertEquals(path, url.encodedPath());
            assertEquals("123", url.queryParameter("resourceVersion"));
            assertEquals("60", url.queryParameter("timeoutSeconds"));
            assertEquals(String.valueOf(watch), url.queryParameter("watch"));
        }
    }
    
    private SharedInformerFactory startInformers() throws IOException {
        when(config.isOutsideCluster()).thenReturn(true);
        ApiClient apiClient =
            new ClientBuilder().build().setBasePath("https://kubernetes.example.test");
        doReturn(apiClient).when(server).getOutsideApiClient();
        when(serviceInformer.getIndexer()).thenReturn(services);
        when(endpointInformer.getIndexer()).thenReturn(endpointCache);
        when(serviceInformer.hasSynced()).thenReturn(true);
        when(endpointInformer.hasSynced()).thenReturn(true);
        try (MockedConstruction<SharedInformerFactory> factories =
            mockConstruction(SharedInformerFactory.class, (factory, context) -> {
                assertSame(apiClient, context.arguments().get(0));
                when(factory.sharedIndexInformerFor(any(CallGenerator.class),
                    eq(V1Service.class), eq(V1ServiceList.class))).thenReturn(serviceInformer);
                when(factory.sharedIndexInformerFor(any(CallGenerator.class),
                    eq(V1Endpoints.class), eq(V1EndpointsList.class)))
                    .thenReturn(endpointInformer);
            })) {
            server.startInformer();
            return factories.constructed().get(0);
        }
    }
    
}
