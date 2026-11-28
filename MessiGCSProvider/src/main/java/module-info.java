module messi.provider.gcs {
    requires transitive messi.sdk;
    requires transitive messi.avro;
    requires property.config;

    requires com.google.auth.oauth2;
    requires com.google.auth;
    requires gax;
    requires google.cloud.core;
    requires transitive google.cloud.storage;

    provides no.cantara.messi.api.MessiClientFactory with no.cantara.messi.cloudstorage.GCSMessiClientFactory;

    exports no.cantara.messi.cloudstorage;
}
