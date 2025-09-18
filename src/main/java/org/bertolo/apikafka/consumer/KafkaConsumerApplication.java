package org.bertolo.apikafka.consumer;

import org.bertolo.apikafka.dto.OrdemCompra;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
public class KafkaConsumerApplication {
    private final Logger log = LoggerFactory.getLogger(KafkaConsumerApplication.class);

    @KafkaListener(topics = "ordem-compra", groupId = "grupo_ordem_compra")
    public void consumirOrdemCompra(OrdemCompra ordem, Acknowledgment ack) {
        try {
            this.log.info("Ordem de compra recebido: {}", ordem);

            ack.acknowledge();
        } catch(Exception e) {
            this.log.error("Erro ao processar a ordem de compra: {}", e.getMessage());
        }



    }
}
