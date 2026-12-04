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

public class TestUser implements Serializable {
    private int id;
    private String name;
    private Integer favoriteNumber;
    private TestInnerObject innerObject;

    public TestUser() { }

    public TestUser(int id, String name, Integer favoriteNumber, TestInnerObject innerObject) {
        this.id = id;
        this.name = name;
        this.favoriteNumber = favoriteNumber;
        this.innerObject = innerObject;
    }

    public int getId() {
        return id;
    }

    public void setId(int id) {
        this.id = id;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public Integer getFavoriteNumber() {
        return favoriteNumber;
    }

    public void setFavoriteNumber(Integer favoriteNumber) {
        this.favoriteNumber = favoriteNumber;
    }

    public TestInnerObject getInnerObject() {
        return innerObject;
    }

    public void setInnerObject(TestInnerObject innerObject) {
        this.innerObject = innerObject;
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof TestUser testUser)) {
            return false;
        }
        return id == testUser.id && Objects.equals(name, testUser.name)
                   && Objects.equals(favoriteNumber, testUser.favoriteNumber)
                   && Objects.equals(innerObject, testUser.innerObject);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, name, favoriteNumber, innerObject);
    }

    @Override
    public String toString() {
        return "TestUser{" + "id=" + id + ", name='" + name + '\'' + ", favoriteNumber=" + favoriteNumber + ", inner=" + innerObject
                   + '}';
    }
}
