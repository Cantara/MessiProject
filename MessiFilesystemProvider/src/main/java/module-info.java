module messi.provider.filesystem {
    requires transitive messi.sdk;
    requires transitive messi.avro;
    requires property.config;

    provides no.cantara.messi.api.MessiClientFactory with no.cantara.messi.filesystem.FilesystemMessiClientFactory;

    exports no.cantara.messi.filesystem;
}
