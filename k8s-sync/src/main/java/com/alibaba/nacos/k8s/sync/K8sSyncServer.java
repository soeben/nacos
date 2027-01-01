/*
 * Copyright 1999-2022 Alibaba Group Holding Ltd.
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

import com.alibaba.nacos.common.utils.ThreadUtils;
import com.alibaba.nacos.naming.core.InstanceOperatorClientImpl;
import com.alibaba.nacos.naming.core.ServiceOperatorV2Impl;
import io.kubernetes.client.informer.SharedInformer;
import io.kubernetes.client.informer.SharedIndexInformer;
import io.kubernetes.client.informer.SharedInformerFactory;
import io.kubernetes.client.informer.cache.Lister;
import io.kubernetes.client.openapi.ApiClient;
import io.kubernetes.client.openapi.apis.CoreV1Api;
import io.kubernetes.client.openapi.models.V1Endpoints;
import io.kubernetes.client.openapi.models.V1EndpointsList;
import io.kubernetes.client.openapi.models.V1Service;
import io.kubernetes.client.openapi.models.V1ServiceList;
import io.kubernetes.client.util.ClientBuilder;
import io.kubernetes.client.util.KubeConfig;
import okhttp3.OkHttpClient;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;

/**
 * Manage Kubernetes informers and connect both event handlers to a shared reconciler.
 *
 * @author EmanuelGi
 */
@Component
public class K8sSyncServer {
    
    private static final long SYNC_TIMEOUT_MILLIS = 30000L;
    
    private final K8sSyncConfig k8sSyncConfig;
    
    private final ServiceOperatorV2Impl serviceOperatorV2;
    
    private final InstanceOperatorClientImpl instanceOperatorClient;
    
    private SharedInformerFactory factory;
    
    public K8sSyncServer(K8sSyncConfig k8sSyncConfig, ServiceOperatorV2Impl serviceOperatorV2,
        InstanceOperatorClientImpl instanceOperatorClient) {
        this.k8sSyncConfig = k8sSyncConfig;
        this.serviceOperatorV2 = serviceOperatorV2;
        this.instanceOperatorClient = instanceOperatorClient;
    }
    
    /**
     * Start synchronization if enabled.
     *
     * @throws IOException io exception
     */
    @EventListener(ApplicationReadyEvent.class)
    public void start() throws IOException {
        if (!k8sSyncConfig.isEnabled()) {
            Loggers.MAIN.info("The Nacos k8s-sync is disabled.");
            return;
        }
        Loggers.MAIN.info("Starting Nacos k8s-sync ...");
        startInformer();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            Loggers.MAIN.info("Stopping Nacos k8s-sync ...");
            stop();
            Loggers.MAIN.info("Nacos k8s-sync stopped...");
        }));
    }
    
    /**
     * Register both handlers before starting the Service and Endpoints informers.
     *
     * @throws IOException io exception
     */
    public void startInformer() throws IOException {
        ApiClient apiClient = createApiClient();
        CoreV1Api coreV1Api = new CoreV1Api(apiClient);
        factory = new SharedInformerFactory(apiClient);
        SharedIndexInformer<V1Service> serviceInformer = createServiceInformer(coreV1Api);
        SharedIndexInformer<V1Endpoints> endpointInformer = createEndpointsInformer(coreV1Api);
        
        K8sServiceReconciler reconciler = new K8sServiceReconciler(instanceOperatorClient,
            serviceOperatorV2, new Lister<>(endpointInformer.getIndexer()));
        serviceInformer.addEventHandler(new K8sServiceEventHandler(reconciler));
        endpointInformer.addEventHandler(new K8sEndpointsEventHandler(
            new Lister<>(serviceInformer.getIndexer()), reconciler));
        
        startAndWaitForSync(serviceInformer, "serviceInformer");
        startAndWaitForSync(endpointInformer, "endpointInformer");
    }
    
    private ApiClient createApiClient() throws IOException {
        ApiClient apiClient = k8sSyncConfig.isOutsideCluster()
            ? getOutsideApiClient() : ClientBuilder.cluster().build();
        OkHttpClient httpClient = apiClient.getHttpClient().newBuilder().build();
        apiClient.setHttpClient(httpClient);
        return apiClient;
    }
    
    private SharedIndexInformer<V1Service> createServiceInformer(CoreV1Api coreV1Api) {
        return factory.sharedIndexInformerFor(
            params -> coreV1Api.listServiceForAllNamespaces()
                .resourceVersion(params.resourceVersion)
                .timeoutSeconds(params.timeoutSeconds)
                .watch(params.watch)
                .buildCall(null),
            V1Service.class, V1ServiceList.class);
    }
    
    private SharedIndexInformer<V1Endpoints> createEndpointsInformer(CoreV1Api coreV1Api) {
        return factory.sharedIndexInformerFor(
            params -> coreV1Api.listEndpointsForAllNamespaces()
                .resourceVersion(params.resourceVersion)
                .timeoutSeconds(params.timeoutSeconds)
                .watch(params.watch)
                .buildCall(null),
            V1Endpoints.class, V1EndpointsList.class);
    }
    
    private void startAndWaitForSync(SharedInformer<?> informer, String name) {
        long startTime = System.currentTimeMillis();
        informer.run();
        while (!informer.hasSynced()) {
            if (System.currentTimeMillis() - startTime > SYNC_TIMEOUT_MILLIS) {
                throw new RuntimeException("Informer " + name + " sync timed out");
            }
            ThreadUtils.sleep(100L);
        }
    }
    
    /**
     * Create the Kubernetes API client using the configured kubeconfig.
     */
    public ApiClient getOutsideApiClient() throws IOException {
        String kubeConfigPath = k8sSyncConfig.getKubeConfig();
        return ClientBuilder
            .kubeconfig(KubeConfig.loadKubeConfig(
                Files.newBufferedReader(Paths.get(kubeConfigPath), StandardCharsets.UTF_8)))
            .build();
    }
    
    /**
     * Request shutdown of the registered informers.
     */
    public void stop() {
        if (factory != null) {
            factory.stopAllRegisteredInformers();
        }
    }
}
