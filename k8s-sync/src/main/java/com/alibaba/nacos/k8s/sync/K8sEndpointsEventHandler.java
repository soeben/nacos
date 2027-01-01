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
import io.kubernetes.client.informer.ResourceEventHandler;
import io.kubernetes.client.informer.cache.Lister;
import io.kubernetes.client.openapi.models.V1Endpoints;
import io.kubernetes.client.openapi.models.V1Service;
import io.kubernetes.client.openapi.models.V1ServicePort;

import java.util.List;

/**
 * Handles Kubernetes Endpoints events for Nacos synchronization.
 */
class K8sEndpointsEventHandler implements ResourceEventHandler<V1Endpoints> {
    
    private final Lister<V1Service> serviceLister;
    
    private final K8sServiceReconciler reconciler;
    
    K8sEndpointsEventHandler(Lister<V1Service> serviceLister, K8sServiceReconciler reconciler) {
        this.serviceLister = serviceLister;
        this.reconciler = reconciler;
    }
    
    @Override
    public void onAdd(V1Endpoints endpoints) {
        syncEndpoints(endpoints);
    }
    
    @Override
    public void onUpdate(V1Endpoints oldEndpoints, V1Endpoints newEndpoints) {
        syncEndpoints(newEndpoints);
    }
    
    /**
     * Uses the event to identify the service to reconcile. The Service cache supplies
     * the ports and the Endpoints cache supplies the ready addresses.
     */
    private void syncEndpoints(V1Endpoints endpoints) {
        if (endpoints.getMetadata() == null) {
            return;
        }
        String serviceName = endpoints.getMetadata().getName();
        String namespace = endpoints.getMetadata().getNamespace();
        V1Service service = serviceLister.namespace(namespace).get(serviceName);
        if (service == null || service.getSpec() == null) {
            return;
        }
        List<V1ServicePort> servicePorts = service.getSpec().getPorts();
        if (servicePorts == null) {
            return;
        }
        try {
            if (reconciler.reconcileService(namespace, serviceName, servicePorts)) {
                Loggers.MAIN.info("sync instances, namespace: {}, serviceName: {}", namespace,
                    serviceName);
            }
        } catch (NacosException e) {
            Loggers.MAIN.warn("Failed to sync instances, namespace: {}, serviceName: {}", namespace,
                serviceName, e);
        }
    }
    
    @Override
    public void onDelete(V1Endpoints endpoints, boolean deletedFinalStateUnknown) {
        if (endpoints.getMetadata() == null) {
            return;
        }
        String serviceName = endpoints.getMetadata().getName();
        String namespace = endpoints.getMetadata().getNamespace();
        try {
            if (reconciler.unregisterEndpoints(namespace, serviceName, endpoints)) {
                Loggers.MAIN.info("delete instances, namespace: {}, serviceName: {}", namespace,
                    serviceName);
            }
        } catch (NacosException e) {
            Loggers.MAIN.warn("Failed to delete instances, namespace: {}, serviceName: {}",
                namespace, serviceName, e);
        }
    }
}
