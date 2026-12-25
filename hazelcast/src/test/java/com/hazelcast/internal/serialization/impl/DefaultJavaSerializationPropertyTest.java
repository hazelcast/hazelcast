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

package com.hazelcast.internal.serialization.impl;

import com.hazelcast.config.Config;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.nio.serialization.HazelcastSerializationException;
import com.hazelcast.spi.properties.ClusterProperty;
import com.hazelcast.test.HazelcastSerialClassRunner;
import com.hazelcast.test.HazelcastTestSupport;
import com.hazelcast.test.annotation.ParallelJVMTest;
import com.hazelcast.test.annotation.QuickTest;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.io.Serializable;
import java.io.Externalizable;
import java.io.IOException;
import java.io.ObjectInput;
import java.io.ObjectOutput;
import java.util.List;
import java.util.ArrayList;

import static com.hazelcast.test.Accessors.getSerializationService;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;

@RunWith(HazelcastSerialClassRunner.class)
@Category({QuickTest.class, ParallelJVMTest.class})
public class DefaultJavaSerializationPropertyTest extends HazelcastTestSupport {

    @Test
    public void defaultMode_serializesSerializableClass() {
        HazelcastInstance instance = createHazelcastInstance(new Config());

        assertNotNull(getSerializationService(instance).toData(new ClassA()));
    }

    @Test
    public void disabledMode_rejectsJavaSerializationButAllowsBuiltInTypes() {
        Config config = new Config();
        config.setProperty(ClusterProperty.SERIALIZATION_JAVA_DEFAULT_SERIALIZATION_DISABLE.getName(), "true");
        HazelcastInstance instance = createHazelcastInstance(config);

        assertThrows(HazelcastSerializationException.class,
                () -> getSerializationService(instance).toData(new ClassA()));
        assertNotNull(getSerializationService(instance).toData("string"));
        assertNotNull(getSerializationService(instance).toData(42));
    }

    @Test
    public void systemProperty_disablesJavaSerializationWithoutConfigProperty() {
        String propertyName = ClusterProperty.SERIALIZATION_JAVA_DEFAULT_SERIALIZATION_DISABLE.getName();
        String previousValue = System.getProperty(propertyName);
        System.setProperty(propertyName, "true");
        try {
            HazelcastInstance instance = createHazelcastInstance(new Config());

            assertThrows(HazelcastSerializationException.class,
                    () -> getSerializationService(instance).toData(new ClassA()));
        } finally {
            if (previousValue == null) {
                System.clearProperty(propertyName);
            } else {
                System.setProperty(propertyName, previousValue);
            }
        }
    }

    @Test
    public void disabledMode_rejectsExternalizableClass() {
        Config config = new Config();
        config.setProperty(ClusterProperty.SERIALIZATION_JAVA_DEFAULT_SERIALIZATION_DISABLE.getName(), "true");
        HazelcastInstance instance = createHazelcastInstance(config);

        assertThrows(HazelcastSerializationException.class,
                () -> getSerializationService(instance).toData(new ExternalizableClass()));
    }

    @Test
    public void reportMode_logsEachClassOnlyOnce() {
        LoggerContext context = (LoggerContext) LogManager.getContext(false);
        Configuration loggingConfiguration = context.getConfiguration();
        TestAppender appender = new TestAppender();
        appender.start();
        loggingConfiguration.addAppender(appender);
        loggingConfiguration.getRootLogger().addAppender(appender, null, null);
        context.updateLoggers();

        Config config = new Config();
        config.setProperty(ClusterProperty.SERIALIZATION_JAVA_DEFAULT_SERIALIZATION_REPORT.getName(), "true");
        HazelcastInstance instance = createHazelcastInstance(config);

        getSerializationService(instance).toData(new ClassA());
        getSerializationService(instance).toData(new ClassA());
        getSerializationService(instance).toData(new ClassB());

        assertEquals(2, appender.warnings.size());
        assertEquals(1, appender.warnings.stream().filter(message -> message.endsWith(ClassA.class.getName())).count());
        assertEquals(1, appender.warnings.stream().filter(message -> message.endsWith(ClassB.class.getName())).count());
    }

    private static class ClassA implements Serializable {
        private static final long serialVersionUID = 1L;
    }

    private static class ClassB implements Serializable {
        private static final long serialVersionUID = 1L;
    }

    private static class ExternalizableClass implements Externalizable {

        @Override
        public void writeExternal(ObjectOutput out) throws IOException {
        }

        @Override
        public void readExternal(ObjectInput in) throws IOException, ClassNotFoundException {
        }
    }

    private static class TestAppender extends AbstractAppender {

        private final List<String> warnings = new ArrayList<>();

        TestAppender() {
            super(TestAppender.class.getName(), null, null, true, null);
        }

        @Override
        public void append(LogEvent event) {
            String message = event.getMessage().getFormattedMessage();
            if ("com.hazelcast.internal.serialization.impl.SerializationServiceV1".equals(event.getLoggerName())
                    && message.startsWith("Default Java serialization is used for ")) {
                warnings.add(message);
            }
        }
    }
}
