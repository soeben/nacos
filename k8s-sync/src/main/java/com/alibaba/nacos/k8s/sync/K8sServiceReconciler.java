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
import com.alibaba.nacos.api.exception.NacosException;
import com.alibaba.nacos.api.naming.pojo.Instance;
import com.alibaba.nacos.naming.core.InstanceOperator;
import com.alibaba.nacos.naming.core.ServiceOperator;
import com.alibaba.nacos.naming.core.v2.ServiceManager;
import com.alibaba.nacos.naming.core.v2.pojo.Service;
import io.kubernetes.client.custom.IntOrString;
import io.kubernetes.client.informer.cache.Lister;
import io.kubernetes.client.openapi.models.V1EndpointAddress;
import io.kubernetes.client.openapi.models.V1EndpointSubset;
import io.kubernetes.client.openapi.models.V1Endpoints;
import io.kubernetes.client.openapi.models.V1ServicePort;

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Reconciles Kubernetes Service ports and endpoint addresses with Nacos instances.
 * Both informers share this reconciler, so each call keeps its own instance snapshots.
 */
class K8sServiceReconciler {
    
    private final InstanceOperator instanceOperator;
    
    private final ServiceOperator serviceOperator;
    
    private final Lister<V1Endpoints> endpointsLister;
    
    K8sServiceReconciler(InstanceOperator instanceOperator,
        ServiceOperator serviceOperator, Lister<V1Endpoints> endpointsLister) {
        this.instanceOperator = instanceOperator;
        this.serviceOperator = serviceOperator;
        this.endpointsLister = endpointsLister;
    }
    
    /**
     * Reconciles Nacos instances with the Service ports and ready addresses from cached Endpoints.
     * Registers new or changed instances before removing obsolete ones.
     *
     * @return {@code true} if reconciliation completed, even when no changes were needed,
     *         or {@code false} if incomplete data prevented synchronization
     * @throws NacosException if a Nacos operation fails
     */
    boolean reconcileService(String namespace, String serviceName, List<V1ServicePort> servicePorts)
        throws NacosException {
        Service service =
            Service.newService(namespace, Constants.DEFAULT_GROUP, serviceName, false);
        ServiceManager.getInstance().getSingleton(service);
        
        Map<InstanceKey, Instance> obsolete = currentInstances(namespace, serviceName);
        V1Endpoints endpoints = endpointsLister.namespace(namespace).get(serviceName);
        Set<String> readyIps = getReadyIps(namespace, serviceName, endpoints);
        if (readyIps == null) {
            return false;
        }
        if (servicePorts == null) {
            Loggers.MAIN.warn("Skipping sync for {}/{}: Service.spec.ports is null",
                namespace, serviceName);
            return false;
        }
        Map<InstanceKey, Integer> desired = desiredInstances(readyIps, servicePorts);
        Map<InstanceKey, Integer> registrations = new HashMap<>();
        for (Map.Entry<InstanceKey, Integer> entry : desired.entrySet()) {
            Instance current = obsolete.remove(entry.getKey());
            String servicePort = String.valueOf(entry.getValue());
            if (current != null && current.getMetadata() != null
                && servicePort.equals(current.getMetadata().get("servicePort"))) {
                continue;
            }
            registrations.put(entry.getKey(), entry.getValue());
        }
        
        // If a replacement fails to register, keep the old instances until the next event.
        registerInstances(namespace, serviceName, registrations);
        unregisterInstances(namespace, serviceName, obsolete.values());
        return true;
    }
    
    /**
     * Removes all instances before deleting the Nacos service.
     * If any removal fails, the service is retained.
     *
     * @throws NacosException if a Nacos operation fails
     */
    void unregisterService(String namespace, String serviceName) throws NacosException {
        unregisterInstances(namespace, serviceName,
            instanceOperator.listAllInstances(namespace, serviceName));
        serviceOperator.delete(namespace, serviceName);
    }
    
    /**
     * Removes instances whose IPs match ready addresses in the deleted Endpoints object.
     * Retains the Nacos service and instances with other IPs.
     *
     * @return {@code true} if processing completed, even when no instances matched,
     *         or {@code false} if the endpoint data was incomplete
     * @throws NacosException if a Nacos operation fails
     */
    boolean unregisterEndpoints(String namespace, String serviceName, V1Endpoints deleted)
        throws NacosException {
        // The informer removes the cache entry before delivering the delete event.
        Set<String> deletedIps = getReadyIps(namespace, serviceName, deleted);
        if (deletedIps == null) {
            return false;
        }
        for (Instance instance : instanceOperator.listAllInstances(namespace, serviceName)) {
            if (deletedIps.contains(instance.getIp())) {
                instanceOperator.removeInstance(namespace, Constants.DEFAULT_GROUP,
                    serviceName, instance);
            }
        }
        return true;
    }
    
    private Map<InstanceKey, Instance> currentInstances(String namespace, String serviceName)
        throws NacosException {
        Map<InstanceKey, Instance> instances = new HashMap<>();
        for (Instance instance : instanceOperator.listAllInstances(namespace, serviceName)) {
            instances.put(new InstanceKey(instance.getIp(), instance.getPort()), instance);
        }
        return instances;
    }
    
    /**
     * Maps each pair of IP address and numeric target port to its Service port.
     * Uses the Service port when {@code targetPort} is absent and skips named target ports.
     */
    private Map<InstanceKey, Integer> desiredInstances(Set<String> ips,
        List<V1ServicePort> servicePorts) {
        Map<InstanceKey, Integer> instances = new HashMap<>();
        for (V1ServicePort servicePort : servicePorts) {
            IntOrString target = servicePort.getTargetPort();
            if (target != null && !target.isInteger()) {
                continue;
            }
            int targetPort = target == null ? servicePort.getPort() : target.getIntValue();
            // For a shared target port, the last matching Service port wins.
            for (String ip : ips) {
                instances.put(new InstanceKey(ip, targetPort), servicePort.getPort());
            }
        }
        return instances;
    }
    
    private void registerInstances(String namespace, String serviceName,
        Map<InstanceKey, Integer> registrations) throws NacosException {
        for (Map.Entry<InstanceKey, Integer> entry : registrations.entrySet()) {
            InstanceKey key = entry.getKey();
            Instance instance =
                createInstance(key.ip(), key.targetPort(), serviceName, entry.getValue());
            instanceOperator.registerInstance(namespace, Constants.DEFAULT_GROUP,
                serviceName, instance);
        }
    }
    
    private void unregisterInstances(String namespace, String serviceName,
        Collection<? extends Instance> instances) throws NacosException {
        for (Instance instance : instances) {
            instanceOperator.removeInstance(namespace, Constants.DEFAULT_GROUP,
                serviceName, instance);
        }
    }
    
    /**
     * Creates a persistent Nacos instance for a Kubernetes endpoint.
     *
     * @param ip the endpoint IP address
     * @param targetPort the port registered on the Nacos instance
     * @param serviceName the Service name used as the Nacos cluster name
     * @param port the Kubernetes Service port stored in instance metadata
     */
    static Instance createInstance(String ip, int targetPort, String serviceName, int port) {
        Instance instance = new Instance();
        instance.setIp(ip);
        instance.setPort(targetPort);
        instance.setClusterName(serviceName);
        instance.setEphemeral(false);
        instance.setHealthy(true);
        instance.addMetadata("servicePort", String.valueOf(port));
        return instance;
    }
    
    /**
     * Collects ready IP addresses across all endpoint subsets.
     *
     * @return the ready IPs, an empty set if no addresses are ready, or {@code null}
     *         if the endpoint data is incomplete and the caller should skip processing
     */
    private static Set<String> getReadyIps(String namespace, String serviceName,
        V1Endpoints endpoints) {
        if (endpoints == null) {
            Loggers.MAIN.warn("Skipping sync for {}/{}: Endpoints not found in cache",
                namespace, serviceName);
            return null;
        }
        List<V1EndpointSubset> subsets = endpoints.getSubsets();
        if (subsets == null) {
            Loggers.MAIN.warn("Skipping sync for {}/{}: Endpoints.subsets is null",
                namespace, serviceName);
            return null;
        }
        Set<String> ips = new HashSet<>();
        for (V1EndpointSubset subset : subsets) {
            List<V1EndpointAddress> addresses = subset.getAddresses();
            if (addresses == null) {
                Loggers.MAIN.warn("Skipping sync for {}/{}: Endpoints.subsets[].addresses is null",
                    namespace, serviceName);
                return null;
            }
            for (V1EndpointAddress address : addresses) {
                ips.add(address.getIp());
            }
        }
        return ips;
    }
    
    private record InstanceKey(String ip, int targetPort) {
    }
}
