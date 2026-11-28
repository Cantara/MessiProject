module messi.provider.s3 {
    requires transitive messi.sdk;
    requires transitive messi.avro;
    requires property.config;

    requires jdk.net; // the HTTP client of the AWS SDK needs it, and does not say so
    requires software.amazon.awssdk.auth;
    requires software.amazon.awssdk.awscore;
    requires software.amazon.awssdk.core;
    requires software.amazon.awssdk.regions;
    requires transitive software.amazon.awssdk.services.s3;
    requires software.amazon.awssdk.utils;

    provides no.cantara.messi.api.MessiClientFactory with no.cantara.messi.s3.S3MessiClientFactory;

    exports no.cantara.messi.s3;
}
