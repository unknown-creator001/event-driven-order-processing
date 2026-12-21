package learning.events;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.*;
import org.springframework.util.backoff.FixedBackOff;

/** Explicit topic and bounded retry policy, not infinite poison-message retries. */
@Configuration(proxyBeanMethods=false)
public class KafkaConfiguration {
    @Bean NewTopic orderEvents(@Value("${app.topic}") String topic){
        return TopicBuilder.name(topic).partitions(3).replicas(1).build();
    }

    @Bean NewTopic deadLetters(@Value("${app.topic}") String topic){
        // Default DLT routing preserves original partition, so partition counts must match.
        return TopicBuilder.name(topic+".DLT").partitions(3).replicas(1).build();
    }

    @Bean CommonErrorHandler kafkaErrors(KafkaTemplate<String,String> kafka){
        var recoverer=new DeadLetterPublishingRecoverer(kafka, (record,error) ->
                new org.apache.kafka.common.TopicPartition(record.topic()+".DLT",record.partition()));
        // Do not treat a failed DLT publication as successful recovery.
        recoverer.setFailIfSendResultIsError(true);
        var handler=new DefaultErrorHandler(recoverer,new FixedBackOff(500L,2L));
        // Bad schema cannot be corrected by retrying; route directly to DLT.
        handler.addNotRetryableExceptions(IllegalArgumentException.class);
        return handler;
    }
}
