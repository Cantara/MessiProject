module messi.provider.sqs {
    requires transitive messi.sdk;
    requires property.config;
    requires org.slf4j;
    requires de.huxhorn.sulky.ulid;
    requires com.google.protobuf;
    requires com.google.protobuf.util;
    requires com.google.gson; // JsonFormat of protobuf-java-util needs it, and does not say so
    requires jdk.net; // the HTTP client of the AWS SDK needs it, and does not say so
    requires software.amazon.awssdk.auth;
    requires software.amazon.awssdk.awscore;
    requires software.amazon.awssdk.core;
    requires software.amazon.awssdk.http;
    requires software.amazon.awssdk.http.apache5;
    requires software.amazon.awssdk.regions;
    requires transitive software.amazon.awssdk.services.sqs;

    provides no.cantara.messi.api.MessiClientFactory with no.cantara.messi.sqs.SQSMessiClientFactory;

    exports no.cantara.messi.sqs;
}
