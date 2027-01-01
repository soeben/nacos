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

import io.kubernetes.client.informer.ResourceEventHandler;
import io.kubernetes.client.openapi.models.V1Service;
import io.kubernetes.client.openapi.models.V1ServicePort;

import java.util.List;

/**
 * Handles Kubernetes Service events for Nacos synchronization.
 */
class K8sServiceEventHandler implements ResourceEventHandler<V1Service> {
    
    private final K8sServiceReconciler reconciler;
    
    K8sServiceEventHandler(K8sServiceReconciler reconciler) {
        this.reconciler = reconciler;
    }
    
    @Override
    public void onAdd(V1Service service) {
        syncService(service, "add");
    }
    
    @Override
    public void onUpdate(V1Service oldService, V1Service newService) {
        if (oldService.getMetadata() == null || oldService.getSpec() == null) {
            return;
        }
        syncService(newService, "update");
    }
    
    /**
     * Reconciles instances using ports from the incoming Service and ready addresses
     * from the cached Endpoints.
     */
    private void syncService(V1Service service, String action) {
        if (service.getMetadata() == null || service.getSpec() == null) {
            return;
        }
        String serviceName = service.getMetadata().getName();
        String namespace = service.getMetadata().getNamespace();
        List<V1ServicePort> servicePorts = service.getSpec().getPorts();
        try {
            if (reconciler.reconcileService(namespace, serviceName, servicePorts)) {
                Loggers.MAIN.info("{} service, namespace: {}, serviceName: {}", action, namespace,
                    serviceName);
            }
        } catch (Exception e) {
            Loggers.MAIN.warn("Failed to {} service, namespace: {}, serviceName: {}", action,
                namespace, serviceName, e);
        }
    }
    
    @Override
    public void onDelete(V1Service service, boolean deletedFinalStateUnknown) {
        if (service.getMetadata() == null) {
            return;
        }
        String serviceName = service.getMetadata().getName();
        String namespace = service.getMetadata().getNamespace();
        try {
            reconciler.unregisterService(namespace, serviceName);
            Loggers.MAIN.info("delete service, namespace: {}, serviceName: {}", namespace,
                serviceName);
        } catch (Exception e) {
            Loggers.MAIN.warn("Failed to delete service, namespace: {}, serviceName: {}", namespace,
                serviceName, e);
        }
    }
}
