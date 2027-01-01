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

import com.alibaba.nacos.api.exception.NacosException;
import io.kubernetes.client.informer.cache.Cache;
import io.kubernetes.client.informer.cache.Lister;
import io.kubernetes.client.openapi.models.V1Endpoints;
import io.kubernetes.client.openapi.models.V1ObjectMeta;
import io.kubernetes.client.openapi.models.V1Service;
import io.kubernetes.client.openapi.models.V1ServicePort;
import io.kubernetes.client.openapi.models.V1ServiceSpec;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class K8sEndpointsEventHandlerTest {
    
    private final Cache<V1Service> services = new Cache<>();
    
    @Mock
    private K8sServiceReconciler reconciler;
    
    private K8sEndpointsEventHandler handler;
    
    @BeforeEach
    void setUp() {
        handler = new K8sEndpointsEventHandler(new Lister<>(services), reconciler);
    }
    
    @Test
    void testIgnoreEventsWithoutMetadata() {
        V1Endpoints invalid = new V1Endpoints();
        
        handler.onAdd(invalid);
        handler.onUpdate(new V1Endpoints().metadata(metadata()), invalid);
        handler.onDelete(invalid, false);
        
        verifyNoInteractions(reconciler);
    }
    
    @Test
    void testEndpointEventsSkipMissingServiceSpecOrPorts() {
        V1Endpoints current = new V1Endpoints().metadata(metadata());
        services.add(new V1Service().metadata(metadata().namespace("other"))
            .spec(new V1ServiceSpec().addPortsItem(new V1ServicePort().port(80))));
        
        handler.onAdd(current);
        services.add(new V1Service().metadata(metadata()));
        handler.onUpdate(current, current);
        services.update(new V1Service().metadata(metadata()).spec(new V1ServiceSpec().ports(null)));
        handler.onUpdate(current, current);
        
        verifyNoInteractions(reconciler);
    }
    
    @Test
    void testUpdateReadsCurrentServicePortsInSameNamespace() throws NacosException {
        V1Endpoints current = new V1Endpoints().metadata(metadata());
        V1Service service = new V1Service().metadata(metadata())
            .spec(new V1ServiceSpec().addPortsItem(new V1ServicePort().port(81)));
        services.add(service);
        
        handler.onUpdate(new V1Endpoints(), current);
        
        verify(reconciler).reconcileService("prod", "orders", service.getSpec().getPorts());
        verifyNoMoreInteractions(reconciler);
    }
    
    @Test
    void testDeleteDoesNotRequireCachedService() throws NacosException {
        V1Endpoints deleted = new V1Endpoints().metadata(metadata());
        
        handler.onDelete(deleted, true);
        
        verify(reconciler).unregisterEndpoints("prod", "orders", deleted);
        verifyNoMoreInteractions(reconciler);
    }
    
    @Test
    void testFailedDeletionCanBeReplayed() throws NacosException {
        V1Endpoints deleted = new V1Endpoints().metadata(metadata());
        when(reconciler.unregisterEndpoints("prod", "orders", deleted))
            .thenThrow(new NacosException(NacosException.SERVER_ERROR, "Removal failed"))
            .thenReturn(true);
        
        handler.onDelete(deleted, false);
        handler.onDelete(deleted, true);
        
        verify(reconciler, times(2)).unregisterEndpoints("prod", "orders", deleted);
    }
    
    private V1ObjectMeta metadata() {
        return new V1ObjectMeta().namespace("prod").name("orders");
    }
}
