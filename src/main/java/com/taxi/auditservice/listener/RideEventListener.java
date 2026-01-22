package com.taxi.auditservice.listener;

import com.rabbitmq.client.Channel;
import com.taxi.events.RideCreatedEvent;
import com.taxi.events.RideDeletedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.*;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Set;

@Component
public class RideEventListener {

    private static final Logger log = LoggerFactory.getLogger(RideEventListener.class);
    private static final String EXCHANGE_NAME = "taxi-exchange";
    private static final String QUEUE_NAME = "audit-ride-queue";

    // Защита от дубликатов
    private final Set<Long> processedRideCreations = ConcurrentHashMap.newKeySet();

    @RabbitListener(
            bindings = @QueueBinding(
                    value = @Queue(
                            name = QUEUE_NAME,
                            durable = "true",
                            arguments = {
                                    @Argument(name = "x-dead-letter-exchange", value = "dlx-exchange"),
                                    @Argument(name = "x-dead-letter-routing-key", value = "dlq.audit")
                            }
                    ),
                    exchange = @Exchange(name = EXCHANGE_NAME, type = "topic", durable = "true"),
                    key = "ride.created"
            )
    )
    public void handleRideCreated(@Payload RideCreatedEvent event, Channel channel,
                                  @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws IOException {
        try {
            // Идемпотентность
            if (!processedRideCreations.add(event.rideId())) {
                log.warn("⚠️ Дубликат события для rideId={}. Игнорируем.", event.rideId());
                channel.basicAck(deliveryTag, false);
                return;
            }

            // Симуляция ошибки для теста DLQ
            if ("CRASH".equalsIgnoreCase(event.pickupLocation())) {
                throw new RuntimeException("Имитация сбоя при обработке поездки");
            }

            log.info("🆕 Новая поездка: ID={}, от {} до {}",
                    event.rideId(), event.pickupLocation(), event.dropoffLocation());
            channel.basicAck(deliveryTag, false);

        } catch (Exception e) {
            log.error("❌ Ошибка при обработке ride.created: {}", event, e);
            channel.basicNack(deliveryTag, false, false); // не возвращать в очередь
        }
    }

    @RabbitListener(
            bindings = @QueueBinding(
                    value = @Queue(
                            name = QUEUE_NAME,
                            durable = "true",
                            arguments = {
                                    @Argument(name = "x-dead-letter-exchange", value = "dlx-exchange"),
                                    @Argument(name = "x-dead-letter-routing-key", value = "dlq.audit")
                            }
                    ),
                    exchange = @Exchange(name = EXCHANGE_NAME, type = "topic", durable = "true"),
                    key = "ride.deleted"
            )
    )
    public void handleRideDeleted(@Payload RideDeletedEvent event, Channel channel,
                                  @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws IOException {
        try {
            log.info("🗑️ Поездка с ID={} удалена.", event.rideId());
            channel.basicAck(deliveryTag, false);
        } catch (Exception e) {
            log.error("❌ Ошибка при обработке ride.deleted: {}", event, e);
            channel.basicNack(deliveryTag, false, false);
        }
    }

    // Слушатель DLQ
    @RabbitListener(
            bindings = @QueueBinding(
                    value = @Queue(name = "audit-ride-queue.dlq", durable = "true"),
                    exchange = @Exchange(name = "dlx-exchange", type = "topic", durable = "true"),
                    key = "dlq.audit"
            )
    )
    public void handleDlqMessages(Object failedMessage) {
        log.error("💀 Сообщение попало в DLQ: {}", failedMessage);
    }
}