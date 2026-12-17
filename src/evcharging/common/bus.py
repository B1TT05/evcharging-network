"""Bus de mensajes: Kafka (producción) e implementación en memoria (pruebas)."""

from __future__ import annotations

import json
import logging
import threading
import time
from collections import defaultdict
from collections.abc import Callable, Iterable
from typing import Any, Protocol

log = logging.getLogger(__name__)
rdkafka_log = logging.getLogger("librdkafka")

Handler = Callable[[str, str | None, dict[str, Any]], None]


class Publisher(Protocol):
    def publish(self, topic: str, value: dict[str, Any], key: str | None = None) -> None: ...


class KafkaBus:
    """Productor idempotente + consumidores con confirmación tras procesar.

    * ``acks=all`` + idempotencia: sin duplicados por reintentos del productor.
    * Los consumidores guardan el offset solo después de procesar cada mensaje
      (entrega *al menos una vez*); los manejadores son idempotentes.
    """

    def __init__(self, config: dict[str, Any], client_id: str) -> None:
        from confluent_kafka import Producer

        self._config = {**config, "logger": rdkafka_log}
        self._client_id = client_id
        self._producer = Producer(
            {
                **self._config,
                "client.id": client_id,
                "enable.idempotence": True,
                "acks": "all",
                "linger.ms": 5,
                "message.timeout.ms": 30000,
            }
        )
        self._poller_stop = threading.Event()
        self._poller = threading.Thread(target=self._poll_loop, name="kafka-poll", daemon=True)
        self._poller.start()

    def _poll_loop(self) -> None:
        while not self._poller_stop.is_set():
            self._producer.poll(0.2)

    @staticmethod
    def _on_delivery(err: Any, msg: Any) -> None:
        if err is not None:
            log.error("Kafka: mensaje no entregado a %s: %s", msg.topic(), err)

    def publish(self, topic: str, value: dict[str, Any], key: str | None = None) -> None:
        data = json.dumps(value, ensure_ascii=False, default=str).encode("utf-8")
        try:
            self._producer.produce(
                topic, value=data, key=key.encode() if key else None, on_delivery=self._on_delivery
            )
        except BufferError:
            self._producer.poll(1)
            self._producer.produce(topic, value=data, key=key.encode() if key else None)

    def flush(self, timeout: float = 10.0) -> int:
        return int(self._producer.flush(timeout))

    def healthy(self, timeout: float = 3.0) -> bool:
        try:
            self._producer.list_topics(timeout=timeout)
            return True
        except Exception:
            return False

    def ensure_topics(self, topics: Iterable[str], partitions: int = 1) -> None:
        from confluent_kafka.admin import AdminClient, NewTopic  # type: ignore[attr-defined]

        admin = AdminClient(self._config)
        existing = set(admin.list_topics(timeout=10).topics)
        new = [NewTopic(t, num_partitions=partitions) for t in topics if t not in existing]
        if not new:
            return
        for topic, future in admin.create_topics(new).items():
            try:
                future.result()
            except Exception as exc:
                if "TOPIC_ALREADY_EXISTS" not in str(exc):
                    log.warning("No se pudo crear el topic %s: %s", topic, exc)

    def consume(
        self,
        topics: list[str],
        group_id: str,
        handler: Handler,
        stop: threading.Event,
        offset_reset: str = "earliest",
    ) -> None:
        """Bucle de consumo bloqueante hasta que ``stop`` se active."""
        from confluent_kafka import Consumer, KafkaError

        while not stop.is_set():
            try:
                consumer = Consumer(
                    {
                        **self._config,
                        "group.id": group_id,
                        "client.id": f"{self._client_id}-{group_id}",
                        "auto.offset.reset": offset_reset,
                        "enable.auto.commit": True,
                        "enable.auto.offset.store": False,
                    }
                )
                consumer.subscribe(topics)
            except Exception as exc:
                log.warning("Kafka no disponible (%s); reintento en 3 s", exc)
                stop.wait(3)
                continue
            try:
                while not stop.is_set():
                    msg = consumer.poll(0.5)
                    if msg is None:
                        continue
                    err = msg.error()
                    if err is not None:
                        if err.code() not in (
                            KafkaError._PARTITION_EOF,
                            KafkaError.UNKNOWN_TOPIC_OR_PART,
                        ):
                            log.warning("Kafka: %s", err)
                        continue
                    self._dispatch(msg, handler)
                    consumer.store_offsets(message=msg)
            except Exception:
                log.exception("Error en el consumidor %s; se reinicia", group_id)
                stop.wait(2)
            finally:
                try:
                    consumer.close()
                except Exception:
                    log.debug("Error cerrando consumidor", exc_info=True)

    @staticmethod
    def _dispatch(msg: Any, handler: Handler) -> None:
        try:
            value = json.loads(msg.value())
        except (TypeError, ValueError):
            log.warning("Mensaje no JSON descartado en %s", msg.topic())
            return
        if not isinstance(value, dict):
            log.warning("Mensaje con formato inesperado descartado en %s", msg.topic())
            return
        key = msg.key().decode() if msg.key() else None
        try:
            handler(msg.topic(), key, value)
        except Exception:
            # Un mensaje que rompe el manejador no debe bloquear la partición.
            log.exception("Error procesando mensaje de %s (se descarta)", msg.topic())

    def close(self) -> None:
        self._poller_stop.set()
        self._producer.flush(5)


class InMemoryBus:
    """Bus síncrono en memoria para pruebas unitarias."""

    def __init__(self) -> None:
        self.messages: dict[str, list[tuple[str | None, dict[str, Any]]]] = defaultdict(list)
        self._subscribers: dict[str, list[Handler]] = defaultdict(list)
        self._lock = threading.Lock()

    def publish(self, topic: str, value: dict[str, Any], key: str | None = None) -> None:
        value = json.loads(json.dumps(value, default=str))
        with self._lock:
            self.messages[topic].append((key, value))
            handlers = list(self._subscribers[topic])
        for handler in handlers:
            handler(topic, key, value)

    def flush(self, timeout: float = 0) -> int:
        """Sin cola pendiente: la entrega es síncrona."""
        return 0

    def ensure_topics(self, names: list[str]) -> None:
        """Los topics en memoria se crean al publicar."""

    def subscribe(self, topic: str, handler: Handler) -> None:
        with self._lock:
            self._subscribers[topic].append(handler)

    def values(self, topic: str) -> list[dict[str, Any]]:
        with self._lock:
            return [v for _, v in self.messages[topic]]

    def wait_for(
        self, topic: str, predicate: Callable[[dict[str, Any]], bool], timeout: float = 5.0
    ) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for value in self.values(topic):
                if predicate(value):
                    return value
            time.sleep(0.02)
        raise TimeoutError(f"Sin mensaje esperado en {topic}")
