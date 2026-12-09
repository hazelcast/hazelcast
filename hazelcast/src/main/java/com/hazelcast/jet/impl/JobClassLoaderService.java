/*
 * Copyright (c) 2008-2026, Hazelcast, Inc. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.hazelcast.jet.impl;

import com.hazelcast.core.HazelcastException;
import com.hazelcast.internal.namespace.NamespaceUtil;
import com.hazelcast.internal.namespace.UserCodeNamespaceService;
import com.hazelcast.jet.JetException;
import com.hazelcast.jet.Util;
import com.hazelcast.jet.config.JetConfig;
import com.hazelcast.jet.config.JobConfig;
import com.hazelcast.jet.impl.deployment.ChildFirstClassLoader;
import com.hazelcast.jet.impl.deployment.JetClassLoader;
import com.hazelcast.jet.impl.deployment.JetDelegatingClassLoader;
import com.hazelcast.jet.impl.util.IOUtil;
import com.hazelcast.logging.ILogger;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.properties.ClusterProperty;

import javax.annotation.Nonnull;
import java.io.IOException;
import java.net.URL;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.AccessController;
import java.security.PrivilegedAction;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import static com.hazelcast.jet.Util.idToString;
import static java.util.Collections.unmodifiableMap;

public class JobClassLoaderService {

    // Use ConcurrentHashMap to serialize classloader creation, acquisition and removal for each job.
    // key: jobId
    private final ConcurrentHashMap<Long, JobClassLoaders> classLoaders = new ConcurrentHashMap<>();

    private final ILogger logger;
    private final NodeEngine nodeEngine;
    private final JobRepository jobRepository;

    public JobClassLoaderService(@Nonnull NodeEngine nodeEngine, @Nonnull JobRepository jobRepository) {
        this.logger = nodeEngine.getLogger(getClass());
        this.nodeEngine = nodeEngine;
        this.jobRepository = jobRepository;
    }

    public Map<Long, JobClassLoaders> getClassLoaders() {
        return Collections.unmodifiableMap(classLoaders);
    }

    /**
     * Get or create a Job classloader for a job with given config.
     * <p>
     * It also creates processor classloaders if any are configured.
     * Each execution-phase acquisition must be matched by a call to
     * {@link #tryRemoveClassloadersForJob(long, JobPhase)}. The coordinator phase is tracked once per job.
     *
     * @param config job config to use to create the classloader
     * @param jobId  id of the job
     * @param phase  phase for which the classloader is needed - coordinator/member
     * @return job classloader
     */
    public ClassLoader getOrCreateClassLoader(JobConfig config, long jobId, JobPhase phase) {
        JetConfig jetConfig = nodeEngine.getConfig().getJetConfig();
        JobClassLoaders jobClassLoaders = classLoaders.compute(jobId,
                (k, current) -> {
                    JobClassLoaders result = current;
                    if (current == null) {
                        result = createJobClassLoaders(config, jobId, jetConfig);
                    }
                    result.recordPhase(phase);
                    return result;
                }
        );
        return jobClassLoaders.jobClassLoader();
    }

    private JobClassLoaders createJobClassLoaders(JobConfig config, long jobId, JetConfig jetConfig) {
        return AccessController.doPrivileged(
                (PrivilegedAction<JobClassLoaders>) () -> {
                    logger.fine("Creating job classLoader for job %s", idToString(jobId));
                    ClassLoader parent = parentClassLoader(config, jobId);
                    JetDelegatingClassLoader jobClassLoader;
                    if (!jetConfig.isResourceUploadEnabled()) {
                        jobClassLoader = new JetDelegatingClassLoader(parent);
                    } else {
                        jobClassLoader = new JetClassLoader(nodeEngine.getLogger(JetClassLoader.class),
                                parent, config.getName(), jobId, jobRepository);
                    }

                    Map<String, ClassLoader> processorCls = createProcessorClassLoaders(
                            jobId, config, jobClassLoader
                    );
                    return new JobClassLoaders(jobClassLoader, processorCls);
                });
    }

    private ClassLoader parentClassLoader(JobConfig config, long jobId) {
        // config can be null for light jobs initialized after receiving a packet, but before the
        // InitExecutionOperation was received. We can ignore the classLoaderFactory, because
        // it's not supported anyway for light jobs.
        if (config != null) {
            String userCodeNamespace = config.getUserCodeNamespace();
            if (config.getClassLoaderFactory() != null) {
                // If a UCN is provided as well as this factory, throw an exception to avoid ambiguous behaviour
                if (userCodeNamespace != null) {
                    throw new JetException(String.format("Job %s has both a User Code Namespace job argument and"
                            + " a JobClassLoaderFactory definition provided - these options are mutually exclusive, only one"
                            + " should be used. User Code Namespaces are the modern approach to user code deployment for Jet",
                            Util.idToString(jobId)));
                }
                return config.getClassLoaderFactory().getJobClassLoader();
            }

            // Jet Job UCN arguments must be non-null
            UserCodeNamespaceService nsService = nodeEngine.getNamespaceService();
            if (userCodeNamespace != null) {
                if (!nsService.isEnabled()) {
                    throw new JetException(
                            String.format("User Code Namespace '%s' is defined for jobId=%s, but User Code Namespaces are not "
                                            + "enabled!", userCodeNamespace, Util.idToString(jobId)));
                }
                ClassLoader loader = nsService.getClassLoaderForNamespace(userCodeNamespace);
                if (loader == null) {
                    throw new JetException(
                            String.format("User Code Namespace '%s' is defined for jobId=%s, but the Namespace does not exist",
                                    userCodeNamespace, Util.idToString(jobId)));
                }
                logger.fine("Using User Code Namespace '%s' as parent ClassLoader for job %s",
                        userCodeNamespace, idToString(jobId));
                return loader;
            }
        }

        // Use the UCN default ClassLoader if it's available, else falls back to config ClassLoader
        return NamespaceUtil.getDefaultClassloader(nodeEngine);
    }

    private Map<String, ClassLoader> createProcessorClassLoaders(long jobId, JobConfig jobConfig, ClassLoader parent) {
        logger.fine("Create processor classloader map for job %s", idToString(jobId));
        String customLibDirName = nodeEngine.getProperties().getString(ClusterProperty.PROCESSOR_CUSTOM_LIB_DIR);
        Path customLibDir = Paths.get(customLibDirName);
        Map<String, ClassLoader> classLoaderMap = new HashMap<>();
        for (Entry<String, List<String>> entry : jobConfig.getCustomClassPaths().entrySet()) {
            List<URL> list = entry.getValue().stream()
                                  .map(jar -> {
                                      try {
                                          Path path = IOUtil.resolveAndValidatePath(customLibDir, jar);
                                          return path.toUri().toURL();
                                      } catch (IOException e) {
                                          throw new JetException(e);
                                      }
                                  })
                                  .collect(Collectors.toList());
            URL[] urls = list.toArray(new URL[]{});
            classLoaderMap.put(entry.getKey(), new ChildFirstClassLoader(urls, parent));
        }
        return unmodifiableMap(classLoaderMap);
    }

    /**
     * Prepare processor classloaders for given job for current thread
     *
     * @param jobId id of the job
     */
    public void prepareProcessorClassLoaders(long jobId) {
        ProcessorClassLoaderTLHolder.putAll(getProcessorClassLoaders(jobId));
    }

    private Map<String, ClassLoader> getProcessorClassLoaders(long jobId) {
        return classLoaders.get(jobId).processorCls();
    }

    /**
     * Clears processor classloaders from the current thread
     */
    public void clearProcessorClassLoaders() {
        ProcessorClassLoaderTLHolder.remove();
    }

    /**
     * Returns classloader within which the initialization, execution and closing of
     * given processor should be done.
     * <p>
     * It returns processor classloader for a vertex with given name, in a job specified by the id;
     * however if there is no specific processor classloader, this method will return
     * {@link #getClassLoader(long) general job classloader}.
     * <p>
     * This method must be called after the classloader was created by
     * {@link #getOrCreateClassLoader(JobConfig, long, JobPhase)} on this
     * member.
     *
     * @param jobId      job id
     * @param vertexName vertex name
     * @return processor classloader, null if the classloader is defined neither for the vertex, nor the job
     */
    public ClassLoader getProcessorClassLoader(long jobId, String vertexName) {
        JobClassLoaders jobClassLoaders = classLoaders.get(jobId);
        if (jobClassLoaders != null) {
            ClassLoader classLoader = jobClassLoaders.processorCl(vertexName);
            return classLoader == null ? getClassLoader(jobId) : classLoader;
        } else {
            throw new HazelcastException("JobClassLoaders for jobId=" + Util.idToString(jobId)
                    + " requested, but it does not exists");
        }
    }

    /**
     * Try to remove and close/shutdown job classloader and any processor
     * classloaders for given job
     * <p>
     * Removes the classloaders when the coordinator and all execution attempts have released them.
     */
    public void tryRemoveClassloadersForJob(long jobId, JobPhase phase) {
        logger.finest("Try remove classloaders for jobId=%s, phase=%s", idToString(jobId), phase);
        classLoaders.compute(jobId, (k, jobClassLoaders) -> {
            if (jobClassLoaders == null) {
                logger.warning("JobClassLoaders for jobId=" + idToString(jobId) + " already removed");
                return null;
            }

            int referenceCount = jobClassLoaders.removePhase(phase);
            if (referenceCount == 0) {
                logger.finest("JobClassLoaders referenceCount = 0, removing classloaders for jobId=%s",
                        idToString(jobId));
                Map<String, ClassLoader> processorCls = jobClassLoaders.processorCls();
                if (processorCls != null) {
                    for (ClassLoader cl : processorCls.values()) {
                        try {
                            ((ChildFirstClassLoader) cl).close();
                        } catch (IOException e) {
                            logger.warning("Exception when closing processor classloader", e);
                        }
                    }
                }
                // the class loader might not have been initialized if the job failed before that
                JetDelegatingClassLoader jobClassLoader = jobClassLoaders.jobClassLoader();
                jobClassLoader.shutdown();

                logger.fine("Finish JobClassLoaders referenceCount = 0," +
                        " removing classloaders for jobId=%s", idToString(jobId));
                // Removes the item from the map
                return null;
            } else {
                logger.finest("JobClassLoaders refCount > 0, NOT removing classloaders for jobId=%s", idToString(jobId));
                return jobClassLoaders;
            }
        });
    }

    /**
     * Returns the job classloader for the job with given id.
     *
     * @param jobId job id
     * @return the job classloader, null if the classloader hasn't been created yet or was already destroyed
     */
    public JetDelegatingClassLoader getClassLoader(long jobId) {
        JobClassLoaders jobClassLoaders = classLoaders.get(jobId);
        return jobClassLoaders == null ? null : jobClassLoaders.jobClassLoader;
    }

    /**
     * Phase where the classloader is needed
     */
    public enum JobPhase {

        /**
         * Needed on job coordinator (master) for Pipeline/DAG deserialization and MetaSupplier init/get/close
         */
        COORDINATOR,

        /**
         * Needed on member for ExecutionPlan deserialization, ProcessorSupplier init/get/close and Processors
         */
        EXECUTION
    }

    /**
     * Holds the job classloader and any configured processor classloaders
     * for one job on this member.
     * <p>
     * An execution attempt for a regular job acquires a reference to deserialize
     * its plan before it can reserve the job ID. It can therefore share these
     * classloaders with a previous execution that is still cleaning up.
     * The service closes the classloaders once the coordinator and all
     * execution attempts have released their references.
     */
    private static class JobClassLoaders {

        private final JetDelegatingClassLoader jobClassLoader;
        private final Map<String, ClassLoader> processorCls;

        private boolean coordinatorPhase;
        private int executionReferences;

        JobClassLoaders(
                @Nonnull JetDelegatingClassLoader jobClassLoader,
                @Nonnull Map<String, ClassLoader> processorCls
        ) {
            this.jobClassLoader = jobClassLoader;
            this.processorCls = unmodifiableMap(processorCls);
        }

        public JetDelegatingClassLoader jobClassLoader() {
            return jobClassLoader;
        }

        public Map<String, ClassLoader> processorCls() {
            return processorCls;
        }

        public ClassLoader processorCl(String key) {
            return processorCls.get(key);
        }

        public synchronized void recordPhase(JobPhase phase) {
            if (phase == JobPhase.EXECUTION) {
                executionReferences++;
            } else {
                coordinatorPhase = true;
            }
        }

        public synchronized int removePhase(JobPhase phase) {
            if (phase == JobPhase.EXECUTION) {
                assert executionReferences > 0 : "No execution classloader reference to release";
                executionReferences--;
            } else {
                coordinatorPhase = false;
            }
            return executionReferences + (coordinatorPhase ? 1 : 0);
        }

        @Override
        public synchronized String toString() {
            return "JobClassLoaders{" +
                    "coordinatorPhase=" + coordinatorPhase +
                    ", executionReferences=" + executionReferences +
                    '}';
        }
    }
}
