module messi.sdk {
    requires transitive property.config;
    requires org.slf4j;
    requires transitive com.google.protobuf;
    requires transitive de.huxhorn.sulky.ulid;

    provides no.cantara.messi.api.MessiClientFactory with
            no.cantara.messi.discard.DiscardingMessiClientFactory,
            no.cantara.messi.memory.MemoryMessiClientFactory;

    exports no.cantara.messi.api;
    exports no.cantara.messi.protos;
    exports no.cantara.messi.spi;
    exports no.cantara.messi.discard;
    exports no.cantara.messi.memory;
}
