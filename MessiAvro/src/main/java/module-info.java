module messi.avro {
    requires transitive messi.sdk;
    requires property.config;

    requires org.slf4j;
    requires org.apache.avro;
    requires com.fasterxml.jackson.databind;

    exports no.cantara.messi.avro;
}
