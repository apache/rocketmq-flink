package org.apache.flink.connector.rocketmq.source.enumerator.allocate;

import org.apache.flink.connector.rocketmq.source.split.RocketMQSourceSplit;

import org.apache.rocketmq.common.message.MessageQueue;

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

public class AverageAllocateStrategy implements AllocateStrategy {
    @Override
    public String getStrategyName() {
        return AllocateStrategyFactory.STRATEGY_NAME_AVERAGE;
    }

    @Override
    public Map<Integer, Set<RocketMQSourceSplit>> allocate(
            Collection<RocketMQSourceSplit> mqAll, int parallelism) {
        return allocate(mqAll, parallelism, 0);
    }

    @Override
    public Map<Integer, Set<RocketMQSourceSplit>> allocate(
            Collection<RocketMQSourceSplit> mqAll, int parallelism, int globalAssignedNumber) {
        Map<Integer, Set<RocketMQSourceSplit>> result = new HashMap<>();
        for (RocketMQSourceSplit mq : mqAll) {
            int readerIndex =
                    this.getSplitOwner(mq.getTopic(), globalAssignedNumber++, parallelism);
            result.computeIfAbsent(readerIndex, k -> new HashSet<>()).add(mq);
        }
        return result;
    }

    public Map<Integer, Set<RocketMQSourceSplit>> allocateWithCurrentLoad(
            Collection<RocketMQSourceSplit> splits,
            int parallelism,
            int cursor,
            Map<Integer, Set<RocketMQSourceSplit>> assignments) {
        int[] load = new int[parallelism];
        Map<MessageQueue, Integer> owners = new HashMap<>();
        assignments.forEach(
                (reader, ownedSplits) ->
                        ownedSplits.stream()
                                .filter(RocketMQSourceSplit::getIsIncrease)
                                .forEach(
                                        split -> {
                                            if (owners.putIfAbsent(split.getMessageQueue(), reader)
                                                    == null) {
                                                load[reader]++;
                                            }
                                        }));
        Map<Integer, Set<RocketMQSourceSplit>> result = new HashMap<>();
        for (RocketMQSourceSplit split : splits) {
            MessageQueue queue = split.getMessageQueue();
            int preferred = getSplitOwner(split.getTopic(), cursor++, parallelism);
            Integer owner = owners.get(queue);
            if (owner == null) {
                owner = preferred;
                for (int step = 1; step < parallelism; step++) {
                    int candidate = (preferred + step) % parallelism;
                    if (load[candidate] < load[owner]) {
                        owner = candidate;
                    }
                }
                owners.put(queue, owner);
                load[owner]++;
            }
            result.computeIfAbsent(owner, ignored -> new HashSet<>()).add(split);
        }
        return result;
    }

    private int getSplitOwner(String topic, int partition, int numReaders) {
        int startIndex = ((topic.hashCode() * 31) & 0x7FFFFFFF) % numReaders;

        // here, the assumption is that the id of RocketMQ partitions are always ascending
        // starting from 0, and therefore can be used directly as the offset clockwise from the
        // start index
        return (startIndex + partition) % numReaders;
    }
}
