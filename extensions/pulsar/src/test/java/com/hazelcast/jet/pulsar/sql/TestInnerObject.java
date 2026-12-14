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

public class TestInnerObject implements Serializable {
    private int a;
    private int b;

    public TestInnerObject() { }

    public TestInnerObject(int a, int b) {
        this.a = a;
        this.b = b;
    }

    public int getA() {
        return a;
    }

    public void setA(int a) {
        this.a = a;
    }

    public int getB() {
        return b;
    }

    public void setB(int b) {
        this.b = b;
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof TestInnerObject other && a == other.a && b == other.b;
    }

    @Override
    public int hashCode() {
        return 31 * a + b;
    }

    @Override
    public String toString() {
        return "TestInnerObject{a=" + a + ", b=" + b + '}';
    }
}
