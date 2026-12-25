# Watch values

How-to guide. Get values when they change. The client reads them again and again.
An S7-400 can also send them by itself: see [Subscribe](#subscribe).

## Start

```java
WatchListener listener = new WatchListener() {
    @Override
    public void changed(ReadResult result) {
        System.out.println(result.address() + " " + (result.isSuccess() ? result.value() : result.failure()));
    }

    @Override
    public void failed(S7Exception failure) {
        System.out.println("the values are stale: " + failure.getMessage());
    }
};
Watch watch = client.watch(List.of(S7Address.parse("DB1.DBD4:REAL"), S7Address.parse("M10.2")),
        Duration.ofSeconds(1), listener);
```

The watch merges neighbours into blocks. To change how, give a
[`ReadPlan`](read-and-write.md#read-the-same-values-again-and-again) instead of the list.

The first read gives every value. Later reads give only the values that changed.

A change that lasts less than the interval can stay unseen. Choose an interval shorter than the shortest change that
matters, and not shorter than you need: each read uses time of the CPU.

Do not wait for another request inside the listener. It would block the other listeners.

## After a lost connection

The watch goes on. It gives the values that did arrive, then calls `failed`, and the client connects again at the next read. After the next read that succeeds,
the watch gives every value again.

## Subscribe

Some CPUs, for example an S7-400, check the variables themselves, and send only the changes. This takes less of the network.

```java
CompletionStage<Subscription> subscription = client.subscribe(
        List.of(S7Address.parse("DB1.DBD4:REAL")), Duration.ofSeconds(1), listener);
```

- The variables are in data blocks, 50 at most, and all the values fit in one message.
- The stage fails on a CPU without the service. Some CPUs do not answer: the stage then fails after the timeout. Use `watch` there.
- After a lost connection the client subscribes again, and gives every value again.

This service was not yet tried on a physical CPU.

## Subscribe by name

`S7PlusClient.subscribe` takes names of variables. The listener is a `SymbolListener`:

| Method | Called when |
|---|---|
| `changed` | A value is new. A wrong name gives its failure here, and the other names work |
| `failed` | The CPU sends nothing any more. The client calls it once for each loss |
| `restarted` | The CPU sends again. `changed` then gives every value again |
| `dropped` | The listener was too slow, and newer values took the place of older ones |

- A subscription of the CPU holds about 25 values. A longer list takes several, up to `PlusLimits.subscriptions()`.
- After a change of the program, the client finds the names again and starts the subscription again.
- A value that does not change gives no message. If the CPU is silent for `PlusLimits.quietCheck()`, the client reads the values and
  compares them. `SymbolSubscription.lastSign()` tells the time of the last proof.

## Stop

Call `watch.close()` or `subscription.close()`. Closing the client also stops both.
