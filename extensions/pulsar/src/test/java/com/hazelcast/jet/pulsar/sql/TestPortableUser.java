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

import com.hazelcast.nio.serialization.Portable;
import com.hazelcast.nio.serialization.PortableReader;
import com.hazelcast.nio.serialization.PortableWriter;
import com.hazelcast.nio.serialization.VersionedPortable;

import java.io.IOException;

public final class TestPortableUser implements VersionedPortable {

    static final int FACTORY_ID = 1;
    static final int CLASS_ID = 1;
    static final int CLASS_VERSION = 1;

    private int id;
    private String name;
    private int favoriteNumber;

    TestPortableUser() {
    }

    TestPortableUser(int id, String name, int favoriteNumber) {
        this.id = id;
        this.name = name;
        this.favoriteNumber = favoriteNumber;
    }

    static Portable create(int classId) {
        return classId == CLASS_ID ? new TestPortableUser() : null;
    }

    @Override
    public int getFactoryId() {
        return FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return CLASS_ID;
    }

    @Override
    public int getClassVersion() {
        return CLASS_VERSION;
    }

    @Override
    public void writePortable(PortableWriter writer) throws IOException {
        writer.writeInt("id", id);
        writer.writeString("name", name);
        writer.writeInt("favoriteNumber", favoriteNumber);
    }

    @Override
    public void readPortable(PortableReader reader) throws IOException {
        id = reader.readInt("id");
        name = reader.readString("name");
        favoriteNumber = reader.readInt("favoriteNumber");
    }
}
