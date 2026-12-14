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

import java.io.Serializable;
import java.util.Objects;

public class TestUser extends TestBasicUser implements Serializable {
    private TestInnerObject innerObject;

    public TestUser() { }

    public TestUser(int id, String name, Integer favoriteNumber, TestInnerObject innerObject) {
        super(id, name, favoriteNumber);
        this.innerObject = innerObject;
    }

    public TestInnerObject getInnerObject() {
        return innerObject;
    }

    public void setInnerObject(TestInnerObject innerObject) {
        this.innerObject = innerObject;
    }

    @Override
    public boolean equals(Object o) {
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        if (!super.equals(o)) {
            return false;
        }
        TestUser testUser = (TestUser) o;
        return Objects.equals(getInnerObject(), testUser.getInnerObject());
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), getInnerObject());
    }
}
