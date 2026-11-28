module messi.provider.kinesis {
    requires transitive messi.sdk;
    requires property.config;
    requires org.slf4j;
    requires de.huxhorn.sulky.ulid;
    requires com.google.protobuf;
    requires com.fasterxml.jackson.databind;
    requires jdk.net; // the HTTP client of the AWS SDK needs it, and does not say so
    requires software.amazon.awssdk.auth;
    requires software.amazon.awssdk.awscore;
    requires software.amazon.awssdk.core;
    requires software.amazon.awssdk.regions;
    requires transitive software.amazon.awssdk.services.kinesis;

    provides no.cantara.messi.api.MessiClientFactory with no.cantara.messi.kinesis.KinesisMessiClientFactory;

    exports no.cantara.messi.kinesis;
}
