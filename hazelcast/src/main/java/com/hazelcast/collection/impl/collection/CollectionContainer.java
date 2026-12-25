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

package com.hazelcast.collection.impl.collection;

import com.hazelcast.config.CollectionConfig;
import com.hazelcast.internal.cluster.Versions;
import com.hazelcast.logging.ILogger;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import com.hazelcast.nio.serialization.impl.Versioned;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.transaction.TransactionException;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static com.hazelcast.internal.util.MapUtil.createHashMap;

@SuppressWarnings("checkstyle:methodcount")
public abstract class CollectionContainer implements IdentifiedDataSerializable, Versioned {

    public static final int INVALID_ITEM_ID = -1;

    public static final int ID_PROMOTION_OFFSET = 100000;

    protected final Map<Long, TxCollectionItem> txMap = new HashMap<>();
    protected String name;
    protected NodeEngine nodeEngine;
    protected ILogger logger;
    protected Map<Long, CollectionItem> itemMap;
    private long idGenerator;

    protected CollectionContainer() {
    }

    protected CollectionContainer(String name, NodeEngine nodeEngine) {
        this.name = name;
        this.nodeEngine = nodeEngine;
        this.logger = nodeEngine.getLogger(getClass());
    }

    public void init(NodeEngine nodeEngine) {
        this.nodeEngine = nodeEngine;
        this.logger = nodeEngine.getLogger(getClass());
    }

    public String getName() {
        return name;
    }

    public abstract CollectionConfig getConfig();

    public abstract Collection<CollectionItem> getCollection();

    public abstract Map<Long, CollectionItem> getMap();

    public long add(Data value) {
        final CollectionItem item = new CollectionItem(nextId(), value);
        if (getCollection().add(item)) {
            return item.getItemId();
        }
        return INVALID_ITEM_ID;
    }

    public void addBackup(long itemId, Data value) {
        final CollectionItem item = new CollectionItem(itemId, value);
        getMap().put(itemId, item);
    }

    public CollectionItem remove(Data value) {
        final Iterator<CollectionItem> iterator = getCollection().iterator();
        while (iterator.hasNext()) {
            final CollectionItem item = iterator.next();
            if (value.equals(item.getValue())) {
                iterator.remove();
                return item;
            }
        }
        return null;
    }

    public void removeBackup(long itemId) {
        getMap().remove(itemId);
    }

    public int size() {
        return getCollection().size();
    }

    public Map<Long, Data> clear(boolean returnValues) {
        Map<Long, Data> itemIdMap = null;
        Collection<CollectionItem> collection = getCollection();
        if (returnValues) {
            itemIdMap = createHashMap(collection.size());
            for (CollectionItem item : collection) {
                itemIdMap.put(item.getItemId(), item.getValue());
            }
        }
        collection.clear();
        txMap.clear();
        return itemIdMap;
    }

    public void clearBackup(Set<Long> itemIdSet) {
        for (Long itemId : itemIdSet) {
            removeBackup(itemId);
        }
    }

    public boolean contains(Set<Data> valueSet) {
        Collection<CollectionItem> collection = getCollection();
        CollectionItem collectionItem = new CollectionItem(INVALID_ITEM_ID, null);
        for (Data value : valueSet) {
            collectionItem.setValue(value);
            if (!collection.contains(collectionItem)) {
                return false;
            }
        }
        return true;
    }

    public Map<Long, Data> addAll(List<Data> valueList) {
        final int size = valueList.size();
        final Map<Long, Data> map = createHashMap(size);
        List<CollectionItem> list = new ArrayList<>(size);
        for (Data value : valueList) {
            final long itemId = nextId();
            list.add(new CollectionItem(itemId, value));
            map.put(itemId, value);
        }
        getCollection().addAll(list);

        return map;
    }

    public void addAllBackup(Map<Long, Data> valueMap) {
        Map<Long, CollectionItem> map = createHashMap(valueMap.size());
        for (Map.Entry<Long, Data> entry : valueMap.entrySet()) {
            final long itemId = entry.getKey();
            map.put(itemId, new CollectionItem(itemId, entry.getValue()));
        }
        getMap().putAll(map);
    }

    public Map<Long, Data> compareAndRemove(boolean retain, Set<Data> valueSet) {
        Map<Long, Data> itemIdMap = new HashMap<>();
        final Iterator<CollectionItem> iterator = getCollection().iterator();
        while (iterator.hasNext()) {
            final CollectionItem item = iterator.next();
            final boolean contains = valueSet.contains(item.getValue());
            if ((contains && !retain) || (!contains && retain)) {
                itemIdMap.put(item.getItemId(), item.getValue());
                iterator.remove();
            }
        }
        return itemIdMap;
    }

    public List<Data> getAll() {
        ArrayList<Data> sub = new ArrayList<>(size());
        for (CollectionItem item : getCollection()) {
            sub.add(item.getValue());
        }
        return sub;
    }

    public boolean hasEnoughCapacity(int delta) {
        return size() + delta <= getConfig().getMaxSize();
    }

    /*
     * TX methods
     */

    public Long reserveAdd(UUID transactionId, Data value) {
        if (value != null && !canReserveAdd(transactionId, value)) {
            return null;
        }
        final long itemId = nextId();
        txMap.put(itemId, new TxCollectionItem(itemId, null, transactionId, false));
        return itemId;
    }

    /**
     * A value can be reserved for addition if no value-equal item exists in the backing
     * collection, unless that item is already reserved for removal by the same transaction.
     */
    private boolean canReserveAdd(UUID transactionId, Data value) {
        if (!getCollection().contains(new CollectionItem(INVALID_ITEM_ID, value))) {
            return true;
        }
        for (CollectionItem item : getCollection()) {
            if (value.equals(item.getValue())) {
                TxCollectionItem txItem = txMap.get(item.getItemId());
                if (txItem == null || !txItem.isRemoveOperation()
                        || !transactionId.equals(txItem.getTransactionId())) {
                    return false;
                }
            }
        }
        return true;
    }

    public void reserveAddBackup(long itemId, UUID transactionId) {
        TxCollectionItem item = new TxCollectionItem(itemId, null, transactionId, false);
        Object o = txMap.put(itemId, item);
        if (o != null) {
            logger.severe("Transaction reservation item already exists on the backup member."
                    + " Reservation item ID: " + itemId);
        }
    }

    /**
     * Reserves an item for removal within the given transaction.
     *
     * @param deferredRemove if {@code true}, the item stays in the backing collection until
     *                       commit; if {@code false}, the legacy (pre-5.8) behaviour is used and
     *                       the item is removed from the backing collection immediately
     */
    public CollectionItem reserveRemove(long reservedItemId, Data value, UUID transactionId, boolean deferredRemove) {
        final Iterator<CollectionItem> iterator = getCollection().iterator();
        while (iterator.hasNext()) {
            final CollectionItem item = iterator.next();
            TxCollectionItem existing = txMap.get(item.getItemId());
            if (existing != null && existing.isRemoveOperation()) {
                continue;
            }
            if (value.equals(item.getValue())) {
                if (!deferredRemove) {
                    iterator.remove();
                }
                txMap.put(item.getItemId(), new TxCollectionItem(item)
                        .setTransactionId(transactionId)
                        .setRemoveOperation(true)
                        .setDeferredRemove(deferredRemove));
                return item;
            }
        }
        if (reservedItemId != INVALID_ITEM_ID) {
            return txMap.remove(reservedItemId);
        }
        return null;
    }

    /**
     * Each replica picks the reservation mode from its local cluster version. Primary and
     * backup modes may differ: each replica's item presence stays consistent with its own
     * recorded mode, and backup commit removes the item in both modes.
     */
    public void reserveRemoveBackup(long itemId, UUID transactionId) {
        boolean deferredRemove = isDeferredRemoveEnabled();
        final CollectionItem item = deferredRemove ? getMap().get(itemId) : getMap().remove(itemId);
        if (item == null) {
            throw new TransactionException("Transaction reservation failed on backup member. "
                    + "Reservation item ID: " + itemId);
        }
        txMap.put(itemId, new TxCollectionItem(item)
                .setTransactionId(transactionId)
                .setRemoveOperation(true)
                .setDeferredRemove(deferredRemove));
    }

    /**
     * Since 5.8, items reserved for removal stay in the backing collection until commit.
     */
    public boolean isDeferredRemoveEnabled() {
        return nodeEngine.getClusterService().getClusterVersion().isGreaterOrEqual(Versions.V6_0);
    }

    /**
     * Returns the size of the backing collection as seen by the given transaction,
     * i.e. excluding items which are still present but reserved for removal by it.
     * Items removed concurrently by non-transactional operations are not subtracted twice.
     */
    public int txnSize(UUID transactionId) {
        Set<Long> reservedForRemoval = null;
        for (TxCollectionItem txItem : txMap.values()) {
            if (txItem.isRemoveOperation() && transactionId.equals(txItem.getTransactionId())) {
                if (reservedForRemoval == null) {
                    reservedForRemoval = new HashSet<>();
                }
                reservedForRemoval.add(txItem.getItemId());
            }
        }
        int size = size();
        if (reservedForRemoval == null) {
            return size;
        }
        for (CollectionItem item : getCollection()) {
            if (reservedForRemoval.contains(item.getItemId())) {
                size--;
            }
        }
        return size;
    }

    public void ensureReserve(long itemId) {
        if (txMap.get(itemId) == null) {
            throw new TransactionException("Transaction reservation cannot be found for reservation item ID: "
                    + itemId);
        }
    }

    public void rollbackAdd(long itemId) {
        if (txMap.remove(itemId) == null) {
            logger.warning("Transaction log cannot be found for rolling back 'add()' operation. Missing log item ID: "
                    + itemId);
        }
    }

    public void rollbackAddBackup(long itemId) {
        if (txMap.remove(itemId) == null) {
            logger.warning("Transaction log cannot be found for rolling back 'add()' operation on backup member."
                    + " Missing log item ID: " + itemId);
        }
    }

    public void rollbackRemove(long itemId) {
        TxCollectionItem txItem = txMap.remove(itemId);
        if (txItem == null) {
            logger.warning("Transaction log cannot be found for rolling back 'remove()' operation."
                    + " Missing log item ID: " + itemId);
            return;
        }
        if (!txItem.isDeferredRemove()) {
            restoreRemovedItem(new CollectionItem(itemId, txItem.getValue()));
        }
    }

    public void rollbackRemoveBackup(long itemId) {
        if (txMap.remove(itemId) == null) {
            logger.warning("Transaction log cannot be found for rolling back 'remove()' operation on backup member."
                    + " Missing log item ID: " + itemId);
        }
    }

    /**
     * Restores an item which was removed from the backing collection by a legacy
     * (non-deferred) remove reservation.
     */
    protected void restoreRemovedItem(CollectionItem item) {
        getCollection().add(item);
    }

    public void commitAdd(long itemId, Data value) {
        final TxCollectionItem txItem = txMap.remove(itemId);
        if (txItem == null) {
            throw new TransactionException("Transaction log cannot be found for committing 'add()' operation."
                    + " Missing log item ID: " + itemId);
        }
        CollectionItem item = new CollectionItem(itemId, value);
        getCollection().add(item);
    }

    public void commitAddBackup(long itemId, Data value) {
        txMap.remove(itemId);
        CollectionItem item = new CollectionItem(itemId, value);
        getMap().put(itemId, item);
    }

    public CollectionItem commitRemove(long itemId) {
        TxCollectionItem txItem = txMap.remove(itemId);
        if (txItem == null) {
            logger.warning("Transaction log cannot be found for committing 'remove()' operation."
                    + " Missing log item ID: " + itemId);
        } else if (!txItem.isDeferredRemove()) {
            return txItem;
        }
        final Iterator<CollectionItem> iterator = getCollection().iterator();
        while (iterator.hasNext()) {
            CollectionItem item = iterator.next();
            if (item.getItemId() == itemId) {
                iterator.remove();
                return item;
            }
        }
        logger.warning("Item not found in collection for committing 'remove()' operation."
                + " Missing item ID: " + itemId);
        return null;
    }

    public void commitRemoveBackup(long itemId) {
        if (txMap.remove(itemId) == null) {
            logger.warning("Transaction log cannot be found for committing 'remove()' operation on backup member."
                    + " Missing log item ID:" + itemId);
        }
        getMap().remove(itemId);
    }

    public void rollbackTransaction(UUID transactionId) {
        final Iterator<TxCollectionItem> iterator = txMap.values().iterator();

        while (iterator.hasNext()) {
            final TxCollectionItem txItem = iterator.next();
            if (transactionId.equals(txItem.getTransactionId())) {
                iterator.remove();
                if (txItem.isRemoveOperation() && !txItem.isDeferredRemove()) {
                    restoreRemovedItem(new CollectionItem(txItem.getItemId(), txItem.getValue()));
                }
            }
        }
    }

    public long nextId() {
        return ++idGenerator;
    }

    public long getCurrentId() {
        return idGenerator;
    }

    protected void setId(long itemId) {
        idGenerator = Math.max(itemId + 1, idGenerator);
    }

    public void destroy() {
        onDestroy();
        if (itemMap != null) {
            itemMap.clear();
        }
        txMap.clear();
    }

    protected abstract void onDestroy();

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeString(name);
        final Collection<CollectionItem> collection = getCollection();
        out.writeInt(collection.size());
        for (CollectionItem item : collection) {
            item.writeData(out);
        }
        out.writeInt(txMap.size());
        for (TxCollectionItem txCollectionItem : txMap.values()) {
            txCollectionItem.writeData(out);
        }
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        name = in.readString();
        final int collectionSize = in.readInt();
        final Collection<CollectionItem> collection = getCollection();
        for (int i = 0; i < collectionSize; i++) {
            final CollectionItem item = new CollectionItem();
            item.readData(in);
            collection.add(item);
            setId(item.getItemId());
        }

        final int txMapSize = in.readInt();
        for (int i = 0; i < txMapSize; i++) {
            final TxCollectionItem txCollectionItem = new TxCollectionItem();
            txCollectionItem.readData(in);
            txMap.put(txCollectionItem.getItemId(), txCollectionItem);
            setId(txCollectionItem.itemId);
        }
    }

    @Override
    public int getFactoryId() {
        return CollectionDataSerializerHook.F_ID;
    }
}
