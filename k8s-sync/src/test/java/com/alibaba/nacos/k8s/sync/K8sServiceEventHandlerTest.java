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
import io.kubernetes.client.openapi.models.V1ObjectMeta;
import io.kubernetes.client.openapi.models.V1Service;
import io.kubernetes.client.openapi.models.V1ServicePort;
import io.kubernetes.client.openapi.models.V1ServiceSpec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;

@ExtendWith(MockitoExtension.class)
class K8sServiceEventHandlerTest {
    
    @Mock
    private K8sServiceReconciler reconciler;
    
    @InjectMocks
    private K8sServiceEventHandler handler;
    
    @Test
    void testUpdateUsesNewServicePorts() throws NacosException {
        V1Service previous = service(80);
        V1Service current = service(81);
        
        handler.onUpdate(previous, current);
        
        verify(reconciler).reconcileService("prod", "orders", current.getSpec().getPorts());
        verifyNoMoreInteractions(reconciler);
    }
    
    @Test
    void testIgnoreIncompleteAddAndUpdateEvents() {
        V1Service valid = service(80);
        V1Service missingMetadata = service(80).metadata(null);
        V1Service missingSpec = service(80).spec(null);
        
        handler.onAdd(missingMetadata);
        handler.onAdd(missingSpec);
        handler.onUpdate(missingMetadata, valid);
        handler.onUpdate(missingSpec, valid);
        handler.onUpdate(valid, missingMetadata);
        handler.onUpdate(valid, missingSpec);
        handler.onDelete(missingMetadata, false);
        
        verifyNoInteractions(reconciler);
    }
    
    @Test
    void testDeleteNeedsOnlyMetadata() throws NacosException {
        handler.onDelete(service(80).spec(null), true);
        
        verify(reconciler).unregisterService("prod", "orders");
        verifyNoMoreInteractions(reconciler);
    }
    
    private V1Service service(int port) {
        return new V1Service().metadata(new V1ObjectMeta().namespace("prod").name("orders"))
            .spec(new V1ServiceSpec().addPortsItem(new V1ServicePort().port(port)));
    }
}
