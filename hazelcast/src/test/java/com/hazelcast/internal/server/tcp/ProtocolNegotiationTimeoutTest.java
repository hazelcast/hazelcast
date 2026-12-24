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

package com.hazelcast.internal.server.tcp;

import com.hazelcast.cluster.Address;
import com.hazelcast.config.Config;
import com.hazelcast.config.ServerSocketEndpointConfig;
import com.hazelcast.instance.BuildInfoProvider;
import com.hazelcast.instance.EndpointQualifier;
import com.hazelcast.instance.ProtocolType;
import com.hazelcast.internal.metrics.impl.MetricsRegistryImpl;
import com.hazelcast.internal.networking.ChannelInitializer;
import com.hazelcast.internal.networking.nio.NioChannel;
import com.hazelcast.internal.networking.nio.NioNetworking;
import com.hazelcast.internal.networking.nio.NioOutboundPipeline;
import com.hazelcast.internal.networking.nio.Select_NioNetworkingFactory;
import com.hazelcast.internal.nio.Connection;
import com.hazelcast.internal.server.MockServerContext;
import com.hazelcast.internal.server.NetworkingFactory;
import com.hazelcast.internal.server.ServerConnection;
import com.hazelcast.internal.util.UuidUtil;
import com.hazelcast.logging.ILogger;
import com.hazelcast.logging.impl.LoggingServiceImpl;
import com.hazelcast.spi.properties.HazelcastProperties;
import com.hazelcast.test.HazelcastSerialClassRunner;
import com.hazelcast.test.HazelcastTestSupport;
import com.hazelcast.test.annotation.QuickTest;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.io.IOException;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static com.hazelcast.instance.EndpointQualifier.MEMBER;
import static com.hazelcast.internal.metrics.ProbeLevel.INFO;
import static com.hazelcast.spi.properties.ClusterProperty.IO_INPUT_THREAD_COUNT;
import static com.hazelcast.spi.properties.ClusterProperty.IO_OUTPUT_THREAD_COUNT;
import static com.hazelcast.spi.properties.ClusterProperty.PROTOCOL_NEGOTIATION_TIMEOUT_SECONDS;
import static java.util.Collections.singletonMap;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

@RunWith(HazelcastSerialClassRunner.class)
@Category(QuickTest.class)
public class ProtocolNegotiationTimeoutTest extends HazelcastTestSupport {

    private static final int PORT_NUMBER_UPPER_LIMIT = 5899;

    private int portNumber = 5801;
    private LoggingServiceImpl loggingService;
    private ILogger logger;
    private final NetworkingFactory networkingFactory = new Select_NioNetworkingFactory();
    private final List<TcpServer> servers = new ArrayList<>();
    private final List<MetricsRegistryImpl> registries = new ArrayList<>();

    @Before
    public void setup() {
        loggingService = new LoggingServiceImpl("somegroup", "log4j2", BuildInfoProvider.getBuildInfo(), true, false, null);
        logger = loggingService.getLogger(ProtocolNegotiationTimeoutTest.class);
    }

    @After
    public void tearDown() {
        for (TcpServer server : servers) {
            server.shutdown();
        }
        for (MetricsRegistryImpl registry : registries) {
            registry.shutdown();
        }
    }

    @Test
    public void unifiedOutboundConnection_closedWhenProtocolNegotiationTimesOut() throws Exception {
        TcpServer serverA = newUnifiedTcpServer(1);
        TcpServer serverB = newUnifiedTcpServer(1);
        Address addressB = serverB.getContext().getThisAddress();

        serverA.start();
        serverA.getConnectionManager(MEMBER).getOrConnect(addressB);

        NioNetworking networking = (NioNetworking) serverA.getNetworking();
        assertTrueEventually(() -> assertEquals(1, serverA.getConnectionManager(MEMBER).getConnections().size()));
        ServerConnection connection = serverA.getConnectionManager(MEMBER).getConnections().iterator().next();

        NioChannel channel = networking.getChannels().iterator().next();
        NioOutboundPipeline pipeline = channel.outboundPipeline();
        assertTrueEventually(() -> {
            assertEquals(3, channel.bytesWritten());
            assertTrue(pipeline.totalFramesPending() > 0);
        });

        assertTrueEventually(() -> {
            assertFalse(connection.isAlive());
            assertEquals("Protocol negotiation timed out", connection.getCloseReason());
            assertTrue(serverA.getConnectionManager(MEMBER).getConnections().isEmpty());
            assertTrue(networking.getChannels().isEmpty());
        });
        assertTrue(((ConfigurableMockServerContext) serverA.getContext()).failedConnections.isEmpty());

        // Once peer starts, a subsequent connection attempt should succeed
        serverB.start();
        TcpServerConnection recovered = connect(serverA, addressB);
        assertTrue(recovered.isAlive());
    }

    @Test
    public void unifiedAcceptedConnection_closedWhenProtocolNegotiationTimesOut() throws Exception {
        TcpServer serverA = newUnifiedTcpServer(1);
        Address addressA = serverA.getContext().getThisAddress();
        serverA.start();

        try (Socket rawSocket = new Socket(addressA.getHost(), addressA.getPort())) {
            assertTrueEventually(() -> assertEquals(1, serverA.getConnectionManager(MEMBER).getConnections().size()));
            ServerConnection connection = serverA.getConnectionManager(MEMBER).getConnections().iterator().next();

            assertTrueEventually(() -> {
                assertFalse(connection.isAlive());
                assertEquals("Protocol negotiation timed out", connection.getCloseReason());
                assertTrue(serverA.getConnectionManager(MEMBER).getConnections().isEmpty());
            });
        }
    }

    @Test
    public void unifiedConnection_notClosedWhenProtocolNegotiationTimeoutIsDisabled() throws Exception {
        TcpServer serverA = newUnifiedTcpServer(0);
        TcpServer serverB = newUnifiedTcpServer(0);
        Address addressB = serverB.getContext().getThisAddress();

        serverA.start();
        serverA.getConnectionManager(MEMBER).getOrConnect(addressB);

        assertTrueEventually(() -> assertEquals(1, serverA.getConnectionManager(MEMBER).getConnections().size()));
        ServerConnection connection = serverA.getConnectionManager(MEMBER).getConnections().iterator().next();

        assertTrueAllTheTime(() -> assertTrue(connection.isAlive()), 2);
    }

    @Test
    public void unifiedConnection_staysAliveAfterProtocolNegotiationCompletes() throws Exception {
        TcpServer serverA = newUnifiedTcpServer(1);
        TcpServer serverB = newUnifiedTcpServer(1);
        Address addressA = serverA.getContext().getThisAddress();
        Address addressB = serverB.getContext().getThisAddress();

        serverA.start();
        serverB.start();

        TcpServerConnection connAB = connect(serverA, addressB);
        TcpServerConnection connBA = (TcpServerConnection) serverB.getConnectionManager(MEMBER).get(addressA);
        assertNotNull(connBA);

        assertTrueAllTheTime(() -> {
            assertTrue(connAB.isAlive());
            assertTrue(connBA.isAlive());
        }, 2);
    }

    @Test
    public void advancedNetworkOutboundConnection_closedWhenProtocolNegotiationTimesOut() throws Exception {
        TcpServer serverA = newAdvancedNetworkTcpServer(1);
        TcpServer serverB = newAdvancedNetworkTcpServer(1);
        Address addressB = serverB.getContext().getThisAddress();

        serverA.start();
        serverA.getConnectionManager(MEMBER).getOrConnect(addressB);

        NioNetworking networking = (NioNetworking) serverA.getNetworking();
        assertTrueEventually(() -> assertEquals(1, serverA.getConnectionManager(MEMBER).getConnections().size()));
        ServerConnection connection = serverA.getConnectionManager(MEMBER).getConnections().iterator().next();

        assertTrueEventually(() -> {
            assertFalse(connection.isAlive());
            assertEquals("Protocol negotiation timed out", connection.getCloseReason());
            assertTrue(serverA.getConnectionManager(MEMBER).getConnections().isEmpty());
            assertTrue(networking.getChannels().isEmpty());
        });
        assertTrue(((ConfigurableMockServerContext) serverA.getContext()).failedConnections.isEmpty());
    }

    @Test
    public void advancedNetworkAcceptedConnection_closedWhenProtocolNegotiationTimesOut() throws Exception {
        TcpServer serverA = newAdvancedNetworkTcpServer(1);
        Address addressA = serverA.getContext().getThisAddress();
        serverA.start();

        try (Socket rawSocket = new Socket(addressA.getHost(), addressA.getPort())) {
            assertTrueEventually(() -> assertEquals(1, serverA.getConnectionManager(MEMBER).getConnections().size()));
            ServerConnection connection = serverA.getConnectionManager(MEMBER).getConnections().iterator().next();

            assertTrueEventually(() -> {
                assertFalse(connection.isAlive());
                assertEquals("Protocol negotiation timed out", connection.getCloseReason());
                assertTrue(serverA.getConnectionManager(MEMBER).getConnections().isEmpty());
            });
        }
    }

    @Test
    public void advancedNetworkConnection_staysAliveAfterProtocolNegotiationCompletes() throws Exception {
        TcpServer serverA = newAdvancedNetworkTcpServer(1);
        TcpServer serverB = newAdvancedNetworkTcpServer(1);
        Address addressA = serverA.getContext().getThisAddress();
        Address addressB = serverB.getContext().getThisAddress();

        serverA.start();
        serverB.start();

        TcpServerConnection connAB = connect(serverA, addressB);
        TcpServerConnection connBA = (TcpServerConnection) serverB.getConnectionManager(MEMBER).get(addressA);
        assertNotNull(connBA);

        assertTrueAllTheTime(() -> {
            assertTrue(connAB.isAlive());
            assertTrue(connBA.isAlive());
        }, 2);
    }

    private TcpServer newUnifiedTcpServer(int timeoutSeconds) throws Exception {
        MockServerContext serverContext = newServerContext(timeoutSeconds);
        MetricsRegistryImpl metricsRegistry = newMetricsRegistry();
        ServerSocketRegistry registry = new ServerSocketRegistry(singletonMap(MEMBER, serverContext.serverSocketChannel), true);
        LocalAddressRegistry addressRegistry = new LocalAddressRegistry(logger);
        TcpServer server = new TcpServer(null,
                serverContext,
                registry,
                addressRegistry,
                metricsRegistry,
                networkingFactory.create(serverContext, metricsRegistry),
                qualifier -> new UnifiedChannelInitializer(serverContext));
        servers.add(server);
        return server;
    }

    private TcpServer newAdvancedNetworkTcpServer(int timeoutSeconds) throws Exception {
        MockServerContext serverContext = newServerContext(timeoutSeconds);
        MetricsRegistryImpl metricsRegistry = newMetricsRegistry();

        Config config = new Config();
        config.getAdvancedNetworkConfig().setEnabled(true);
        ServerSocketEndpointConfig memberEndpointConfig = new ServerSocketEndpointConfig();
        memberEndpointConfig.setProtocolType(ProtocolType.MEMBER);
        config.getAdvancedNetworkConfig().setMemberEndpointConfig(memberEndpointConfig);

        ServerSocketRegistry registry = new ServerSocketRegistry(singletonMap(MEMBER, serverContext.serverSocketChannel), false);
        LocalAddressRegistry addressRegistry = new LocalAddressRegistry(logger);
        Function<EndpointQualifier, ChannelInitializer> initializerFn =
                qualifier -> new MemberChannelInitializer(serverContext, memberEndpointConfig);

        TcpServer server = new TcpServer(config,
                serverContext,
                registry,
                addressRegistry,
                metricsRegistry,
                networkingFactory.create(serverContext, metricsRegistry),
                initializerFn);
        servers.add(server);
        return server;
    }

    private MockServerContext newServerContext(int timeoutSeconds) throws Exception {
        while (true) {
            try {
                return new ConfigurableMockServerContext(portNumber++, UuidUtil.newUnsecureUUID(), timeoutSeconds);
            } catch (IOException e) {
                if (portNumber >= PORT_NUMBER_UPPER_LIMIT) {
                    throw e;
                }
            }
        }
    }

    private MetricsRegistryImpl newMetricsRegistry() {
        MetricsRegistryImpl registry = new MetricsRegistryImpl(loggingService.getLogger(MetricsRegistryImpl.class), INFO);
        registries.add(registry);
        return registry;
    }

    private TcpServerConnection connect(TcpServer server, Address address) {
        server.getConnectionManager(MEMBER).getOrConnect(address);

        AtomicReference<TcpServerConnection> ref = new AtomicReference<>();
        assertTrueEventually(() -> {
            Connection c = server.getConnectionManager(MEMBER).get(address);
            assertNotNull(c);
            ref.set((TcpServerConnection) c);
        });
        return ref.get();
    }

    private static final class ConfigurableMockServerContext extends MockServerContext {

        private final HazelcastProperties customProperties;
        private final List<Address> failedConnections = new CopyOnWriteArrayList<>();

        private ConfigurableMockServerContext(int port, UUID memberUuid, int timeoutSeconds) throws Exception {
            super(port, memberUuid);
            Properties props = new Properties();
            props.put(IO_INPUT_THREAD_COUNT.getName(), "1");
            props.put(IO_OUTPUT_THREAD_COUNT.getName(), "1");
            props.put(PROTOCOL_NEGOTIATION_TIMEOUT_SECONDS.getName(), String.valueOf(timeoutSeconds));
            this.customProperties = new HazelcastProperties(props);
        }

        @Override
        public HazelcastProperties properties() {
            return customProperties;
        }

        @Override
        public void onFailedConnection(Address address) {
            failedConnections.add(address);
            super.onFailedConnection(address);
        }
    }
}
