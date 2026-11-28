# MessiTCK

The tests of [the contract](../docs/contract.md). Artifact `no.cantara.messi:messi-tck`, test scope.

A provider extends `MessiClientTck`, `MessiStreamingTck`, `MessiQueuingTck` or `MessiShardTck` and says how to make a
client and what it can do:

```java
public class MyStreamingTest extends MessiStreamingTck {
    @Override
    protected MessiClient createClient() {
        return new MyMessiClient();
    }

    @Override
    protected Set<Capability> capabilities() {
        return EnumSet.of(Capability.STREAMING, Capability.RETAINS);
    }
}
```

Tests of capabilities that are not listed are skipped. `knownDefects()` skips a test by name, with the reason.
