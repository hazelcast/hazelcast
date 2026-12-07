/*
 * Copyright 2026 Hazelcast Inc.
 *
 * Licensed under the Hazelcast Community License (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://hazelcast.com/hazelcast-community-license
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.hazelcast.jet.pulsar.sql;

import com.hazelcast.function.SupplierEx;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.impl.HeapData;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.schema.SchemaInfo;

import java.nio.ByteBuffer;

/** Wraps the Hazelcast binary payload exchanged by Java-format SQL mappings. */
final class PulsarPojoSchema implements Schema<Data> {

    @Override
    public byte[] encode(Data value) {
        return value == null ? null : Schema.BYTES.encode(value.toByteArray());
    }

    @Override
    public Data decode(byte[] bytes) {
        return bytes == null ? null : new HeapData(Schema.BYTES.decode(bytes));
    }

    @Override
    public Data decode(ByteBuffer bytes) {
        return bytes == null ? null : new HeapData(Schema.BYTES.decode(bytes));
    }

    @Override
    public SchemaInfo getSchemaInfo() {
        return Schema.BYTES.getSchemaInfo();
    }

    @Override
    @SuppressWarnings("checkstyle:SuperClone")
    public Schema<Data> clone() {
        // The schema has no mutable state, so readers and writers can share it.
        return this;
    }

    enum Supplier implements SupplierEx<Schema<Data>> {
        INSTANCE;

        @Override
        public Schema<Data> getEx() {
            return new PulsarPojoSchema();
        }
    }

    /**
     * Check if the schema is a PulsarPojoSchema.
     */
    static boolean isPojoSchema(SupplierEx<?> schemaSupplier) {
        return schemaSupplier == Supplier.INSTANCE;
    }
}
