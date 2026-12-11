import asyncio
import csv
import ipaddress
import json
import os
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Optional, Tuple

import aiocoap
from aiocoap import Message, resource
from aiocoap.numbers.codes import Code
from aiocoap.numbers.types import Type
import paho.mqtt.client as mqtt


# ============================================================
# CONFIGURATION
# ============================================================

MQTT_HOST = os.getenv("MQTT_HOST", "192.168.100.2")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_GROUP_ID = os.getenv("MQTT_GROUP_ID", "g02")

# Bridge nay chi xu ly luong A va C cua ESP32-2.
COAP_DEVICE_ID = "esp32-2"
DEFAULT_ESP32_IP = os.getenv("DEFAULT_ESP32_IP", "10.42.0.36")

MQTT_SENSOR_NAME = os.getenv("MQTT_SENSOR_NAME", "temperature")
MQTT_TELEMETRY_TOPIC_FMT = os.getenv(
    "MQTT_TELEMETRY_TOPIC_FMT",
    "ee4266/{group}/{dev}/sensor/{sensor}",
)

# Flow C: LED command
MQTT_COMMAND_TOPIC = (
    f"ee4266/{MQTT_GROUP_ID}/{COAP_DEVICE_ID}/cmd/led"
)
MQTT_COMMAND_ACK_TOPIC = (
    f"ee4266/{MQTT_GROUP_ID}/{COAP_DEVICE_ID}/cmd/led/ack"
)

# Remote CoAP mode control: CON / NON
MQTT_MODE_TOPIC = (
    f"ee4266/{MQTT_GROUP_ID}/{COAP_DEVICE_ID}/cmd/mode"
)
MQTT_MODE_ACK_TOPIC = (
    f"ee4266/{MQTT_GROUP_ID}/{COAP_DEVICE_ID}/cmd/mode/ack"
)

# Remote sampler control: STOP / START
MQTT_CONTROL_TOPIC = (
    f"ee4266/{MQTT_GROUP_ID}/{COAP_DEVICE_ID}/cmd/control"
)
MQTT_CONTROL_ACK_TOPIC = (
    f"ee4266/{MQTT_GROUP_ID}/{COAP_DEVICE_ID}/cmd/control/ack"
)

MAX_QUEUE_SIZE = 500
COAP_BIND_IP = os.getenv("COAP_BIND_IP", "0.0.0.0")
COAP_PORT = int(os.getenv("COAP_PORT", "5683"))

MQTT_PUBACK_TIMEOUT_S = 30
MQTT_COMMAND_ACK_TIMEOUT_S = 10
COAP_COMMAND_TIMEOUT_S = 20

CON_DEDUP_CACHE_SIZE = 512
CON_DEDUP_TTL_S = 247

LOG_DIR = Path(os.getenv("GW_LOG_DIR", "./logs"))
LOG_DIR.mkdir(parents=True, exist_ok=True)


# ============================================================
# UTILITY
# ============================================================

def now_ms() -> int:
    return int(time.time() * 1000)


def iso_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def mqtt_reason_ok(reason_code) -> bool:
    try:
        return int(reason_code) == 0
    except (TypeError, ValueError):
        return not bool(getattr(reason_code, "is_failure", False))


def is_int(value) -> bool:
    return type(value) is int


def normalize_ip_for_uri(ip: str) -> str:
    value = str(ip).strip()
    addr = ipaddress.ip_address(value)

    if isinstance(addr, ipaddress.IPv6Address):
        if addr.ipv4_mapped is not None:
            return str(addr.ipv4_mapped)

    return str(addr)


def json_object_from_bytes(data: bytes) -> dict:
    obj = json.loads(data.decode("utf-8"))
    if not isinstance(obj, dict):
        raise ValueError("payload must be a JSON object")
    return obj


# ============================================================
# TELEMETRY QUEUE ITEM
# ============================================================

@dataclass
class PendingTelemetry:
    msg_key: str
    payload_obj: dict
    raw_payload: bytes
    mqtt_topic: str
    t_accept_ms: int

    t_pub_submit_ms: Optional[int] = None
    t_puback_ms: Optional[int] = None
    puback_event: Optional[asyncio.Event] = None
    puback_ok: bool = False
    mid: Optional[int] = None


# ============================================================
# GATEWAY BRIDGE
# ============================================================

class GatewayBridge:

    def __init__(self, loop: asyncio.AbstractEventLoop):
        self.loop = loop

        # Telemetry FIFO
        self.queue: deque[PendingTelemetry] = deque()
        self.queue_lock = asyncio.Lock()
        self.queue_changed = asyncio.Event()

        # IP hoc duoc tu goi CoAP telemetry cua ESP32-2
        self.device_ips: Dict[str, str] = {}
        self.last_seen_ip: Optional[str] = None

        # CoAP CON duplicate cache
        self.seen_con_order = deque()
        self.seen_con_resp: Dict[
            Tuple[str, int], Tuple[float, Code, bytes]
        ] = {}

        # MQTT PUBACK tracking
        self.inflight_by_mid: Dict[int, PendingTelemetry] = {}
        self.mqtt_connected = asyncio.Event()

        # Command queue: (type, device, command, source_topic)
        self.command_queue: asyncio.Queue = asyncio.Queue()

        self.command_worker_task = None
        self.telemetry_worker_task = None

        self.stats = {
            "coap_rx": 0,
            "coap_dup_mid": 0,
            "gw_enqueued": 0,
            "gw_evicted_oldest": 0,
            "mqtt_puback_ok": 0,
            "mqtt_puback_fail": 0,
            "coap_204_sent": 0,
            "gw_max_q": 0,
            "cmd_rx": 0,
            "cmd_ok": 0,
            "cmd_fail": 0,
        }

        # Paho MQTT: ho tro callback API v2 va v1
        try:
            self.mqttc = mqtt.Client(
                mqtt.CallbackAPIVersion.VERSION2,
                client_id="gw_bridge_m2",
            )
            self.mqttc.on_connect = self._on_mqtt_connect_v2
            self.mqttc.on_disconnect = self._on_mqtt_disconnect_v2
            self.mqttc.on_publish = self._on_mqtt_publish_v2
        except AttributeError:
            self.mqttc = mqtt.Client(client_id="gw_bridge_m2")
            self.mqttc.on_connect = self._on_mqtt_connect_v1
            self.mqttc.on_disconnect = self._on_mqtt_disconnect_v1
            self.mqttc.on_publish = self._on_mqtt_publish_v1

        self.mqttc.on_message = self._on_mqtt_message

        self.csv_path = LOG_DIR / (
            f"gw_m2_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
        )
        self._init_csv()

    # --------------------------------------------------------
    # CSV
    # --------------------------------------------------------

    def _init_csv(self):
        with self.csv_path.open("w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow([
                "iso_time",
                "msg_key",
                "run",
                "dev",
                "boot",
                "seq",
                "esp_ts_ms",
                "value",
                "t_accept_ms",
                "t_pub_submit_ms",
                "t_puback_ms",
                "queue_wait_ms",
                "publish_ack_ms",
                "queue_after_pop",
                "mqtt_topic",
                "status",
            ])

    def _append_csv(self, row):
        with self.csv_path.open("a", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(row)

    # --------------------------------------------------------
    # MQTT CALLBACKS - VERSION 2
    # --------------------------------------------------------

    def _on_mqtt_connect_v2(
        self, client, userdata, flags, reason_code, properties
    ):
        if mqtt_reason_ok(reason_code):
            print(f"[MQTT] Connected {MQTT_HOST}:{MQTT_PORT}")
            subscriptions = [
                (MQTT_COMMAND_TOPIC, 1),
                (MQTT_MODE_TOPIC, 1),
                (MQTT_CONTROL_TOPIC, 1),
            ]
            client.subscribe(subscriptions)
            print(f"[MQTT] Subscribed: {MQTT_COMMAND_TOPIC}")
            print(f"[MQTT] Subscribed: {MQTT_MODE_TOPIC}")
            print(f"[MQTT] Subscribed: {MQTT_CONTROL_TOPIC}")
            self.loop.call_soon_threadsafe(self.mqtt_connected.set)
        else:
            print(f"[MQTT] Connect failed: {reason_code}")

    def _on_mqtt_disconnect_v2(
        self, client, userdata, disconnect_flags, reason_code, properties
    ):
        print(f"[MQTT] Disconnected rc={reason_code}")
        self.loop.call_soon_threadsafe(self._handle_mqtt_disconnect)

    def _on_mqtt_publish_v2(
        self, client, userdata, mid, reason_code, properties
    ):
        ok = mqtt_reason_ok(reason_code)
        self.loop.call_soon_threadsafe(
            self._handle_puback_on_loop, mid, ok
        )

    # --------------------------------------------------------
    # MQTT CALLBACKS - VERSION 1
    # --------------------------------------------------------

    def _on_mqtt_connect_v1(self, client, userdata, flags, rc):
        if rc == 0:
            print(f"[MQTT] Connected {MQTT_HOST}:{MQTT_PORT}")
            client.subscribe([
                (MQTT_COMMAND_TOPIC, 1),
                (MQTT_MODE_TOPIC, 1),
                (MQTT_CONTROL_TOPIC, 1),
            ])
            print(f"[MQTT] Subscribed: {MQTT_COMMAND_TOPIC}")
            print(f"[MQTT] Subscribed: {MQTT_MODE_TOPIC}")
            print(f"[MQTT] Subscribed: {MQTT_CONTROL_TOPIC}")
            self.loop.call_soon_threadsafe(self.mqtt_connected.set)
        else:
            print(f"[MQTT] Connect failed rc={rc}")

    def _on_mqtt_disconnect_v1(self, client, userdata, rc):
        print(f"[MQTT] Disconnected rc={rc}")
        self.loop.call_soon_threadsafe(self._handle_mqtt_disconnect)

    def _on_mqtt_publish_v1(self, client, userdata, mid):
        self.loop.call_soon_threadsafe(
            self._handle_puback_on_loop, mid, True
        )

    # --------------------------------------------------------
    # MQTT CALLBACK COMMON
    # --------------------------------------------------------

    def _handle_mqtt_disconnect(self):
        self.mqtt_connected.clear()

        # Wake worker waiting for PUBACK; keep FIFO items for retry.
        for item in list(self.inflight_by_mid.values()):
            item.puback_ok = False
            if item.puback_event is not None:
                item.puback_event.set()

        self.inflight_by_mid.clear()

    def _on_mqtt_message(self, client, userdata, msg):
        # Paho callback runs on network thread.
        self.loop.call_soon_threadsafe(
            self._queue_command_from_mqtt,
            msg.topic,
            bytes(msg.payload),
        )

    def _handle_puback_on_loop(self, mid: int, ok: bool):
        item = self.inflight_by_mid.pop(mid, None)
        if item is None:
            return

        item.t_puback_ms = now_ms()
        item.puback_ok = ok

        if item.puback_event is not None:
            item.puback_event.set()

    # --------------------------------------------------------
    # VALIDATE AND QUEUE MQTT COMMANDS
    # --------------------------------------------------------

    def _queue_command_from_mqtt(self, topic: str, payload: bytes):
        try:
            obj = json_object_from_bytes(payload)

            # Flow C: LED
            if topic == MQTT_COMMAND_TOPIC:
                required = ("cmd_id", "ver", "ts", "ttl_ms", "led")
                if not all(key in obj for key in required):
                    raise ValueError("missing LED command fields")

                if (
                    not isinstance(obj["cmd_id"], str)
                    or not obj["cmd_id"].strip()
                    or len(obj["cmd_id"]) > 64
                ):
                    raise ValueError("invalid cmd_id")

                for key in ("ver", "ts", "ttl_ms", "led"):
                    if not is_int(obj[key]):
                        raise ValueError(f"{key} must be an integer")

                if obj["ver"] <= 0:
                    raise ValueError("ver must be positive")
                if obj["ts"] <= 0:
                    raise ValueError("ts must be positive")
                if obj["ttl_ms"] <= 0:
                    raise ValueError("ttl_ms must be positive")
                if obj["led"] not in (0, 1):
                    raise ValueError("led must be 0 or 1")

                self.command_queue.put_nowait(
                    ("led", COAP_DEVICE_ID, obj, topic)
                )
                self.stats["cmd_rx"] += 1

                print(
                    f"[CMD-RX] type=LED cmd_id={obj['cmd_id']} "
                    f"led={obj['led']}"
                )

            # Remote mode control: CON / NON
            elif topic == MQTT_MODE_TOPIC:
                mode = obj.get("mode")
                if not isinstance(mode, str):
                    raise ValueError("mode must be a string")

                mode = mode.strip().upper()
                if mode not in ("CON", "NON"):
                    raise ValueError("mode must be CON or NON")

                obj["mode"] = mode

                run_id = obj.get("run_id")
                if run_id is not None:
                    if (
                        not isinstance(run_id, str)
                        or not run_id
                        or len(run_id) >= 48
                        or any(ch not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_." for ch in run_id)
                    ):
                        raise ValueError("run_id must be 1-47 chars: letters, digits, '-', '_' or '.'")

                reset_seq = obj.get("reset_seq", False)
                if not isinstance(reset_seq, bool):
                    raise ValueError("reset_seq must be boolean")
                if reset_seq and run_id is None:
                    raise ValueError("reset_seq=true requires run_id")

                obj["reset_seq"] = reset_seq
                self.command_queue.put_nowait(
                    ("mode", COAP_DEVICE_ID, obj, topic)
                )
                self.stats["cmd_rx"] += 1

                print(
                    f"[CMD-RX] type=MODE mode={mode} "
                    f"run_id={run_id or '(unchanged)'} reset_seq={reset_seq}"
                )

            # Sampler control: STOP / START
            elif topic == MQTT_CONTROL_TOPIC:
                action = obj.get("action")
                if not isinstance(action, str):
                    raise ValueError("action must be a string")

                action = action.strip().upper()
                if action not in ("STOP", "START"):
                    raise ValueError("action must be STOP or START")

                obj["action"] = action
                self.command_queue.put_nowait(
                    ("run", COAP_DEVICE_ID, obj, topic)
                )
                self.stats["cmd_rx"] += 1

                print(f"[CMD-RX] type=CONTROL action={action}")

            else:
                print(f"[CMD-IGNORE] unexpected topic={topic}")

        except Exception as exc:
            print(f"[CMD-BAD] topic={topic} error={exc}")

    # --------------------------------------------------------
    # START / STOP MQTT
    # --------------------------------------------------------

    def start_mqtt(self):
        self.mqttc.connect_async(MQTT_HOST, MQTT_PORT, keepalive=30)
        self.mqttc.loop_start()

        self.telemetry_worker_task = asyncio.create_task(
            self.telemetry_worker()
        )
        self.command_worker_task = asyncio.create_task(
            self.command_worker()
        )

    def stop_mqtt(self):
        try:
            self.mqttc.disconnect()
        except Exception:
            pass

        try:
            self.mqttc.loop_stop()
        except Exception:
            pass

    # --------------------------------------------------------
    # COAP CON DEDUPLICATION
    # --------------------------------------------------------

    def get_cached_con_response(self, peer_ip, mid, is_con):
        if not is_con or mid is None:
            return None

        key = (peer_ip, mid)
        cached = self.seen_con_resp.get(key)
        if cached is None:
            return None

        created, code, body = cached
        if time.monotonic() - created > CON_DEDUP_TTL_S:
            self.seen_con_resp.pop(key, None)
            try:
                self.seen_con_order.remove(key)
            except ValueError:
                pass
            return None

        return code, body

    def remember_con_response(self, peer_ip, mid, is_con, code, body):
        if not is_con or mid is None:
            return

        key = (peer_ip, mid)

        if key not in self.seen_con_resp:
            while len(self.seen_con_order) >= CON_DEDUP_CACHE_SIZE:
                old_key = self.seen_con_order.popleft()
                self.seen_con_resp.pop(old_key, None)
            self.seen_con_order.append(key)

        self.seen_con_resp[key] = (time.monotonic(), code, body)

    # --------------------------------------------------------
    # ACCEPT TELEMETRY INTO FIFO
    # --------------------------------------------------------

    async def accept_to_fifo(
        self, payload_obj: dict, raw_payload: bytes, peer_ip: str
    ):
        dev = str(payload_obj["dev"])
        if dev != COAP_DEVICE_ID:
            raise ValueError(
                f"telemetry device must be {COAP_DEVICE_ID}"
            )

        t_accept = now_ms()
        run = str(payload_obj["run"])
        boot = payload_obj["boot"]
        seq = payload_obj["seq"]
        msg_key = f"{run}:{dev}:{boot}:{seq}"

        self.device_ips[dev] = peer_ip
        self.last_seen_ip = peer_ip

        topic = MQTT_TELEMETRY_TOPIC_FMT.format(
            group=MQTT_GROUP_ID,
            dev=dev,
            sensor=MQTT_SENSOR_NAME,
        )

        item = PendingTelemetry(
            msg_key=msg_key,
            payload_obj=payload_obj,
            raw_payload=raw_payload,
            mqtt_topic=topic,
            t_accept_ms=t_accept,
            puback_event=asyncio.Event(),
        )

        async with self.queue_lock:
            if len(self.queue) >= MAX_QUEUE_SIZE:
                dropped = self.queue.popleft()

                if dropped.mid is not None:
                    self.inflight_by_mid.pop(dropped.mid, None)

                self.stats["gw_evicted_oldest"] += 1
                print(
                    f"[F5-DROP-OLDEST] key={dropped.msg_key} "
                    f"total={self.stats['gw_evicted_oldest']}"
                )

            self.queue.append(item)
            self.stats["gw_enqueued"] += 1
            self.stats["gw_max_q"] = max(
                self.stats["gw_max_q"], len(self.queue)
            )
            q_len = len(self.queue)

        self.stats["coap_204_sent"] += 1
        print(
            f"[F5-ACCEPT] key={msg_key} "
            f"t_accept={t_accept} q_len={q_len} -> 2.04"
        )

        self.queue_changed.set()
        return Code.CHANGED, b'{"status":"queued"}'

    # --------------------------------------------------------
    # TELEMETRY WORKER: FIFO -> MQTT QoS 1 -> PUBACK
    # --------------------------------------------------------

    async def telemetry_worker(self):
        while True:
            await self.mqtt_connected.wait()

            async with self.queue_lock:
                item = self.queue[0] if self.queue else None
                if item is None:
                    self.queue_changed.clear()

            if item is None:
                await self.queue_changed.wait()
                continue

            if not self.mqtt_connected.is_set():
                continue

            item.puback_event.clear()
            item.puback_ok = False
            item.t_puback_ms = None
            item.mid = None

            t_submit = now_ms()
            item.t_pub_submit_ms = t_submit

            try:
                info = self.mqttc.publish(
                    item.mqtt_topic,
                    item.raw_payload,
                    qos=1,
                    retain=False,
                )
            except Exception as exc:
                self.stats["mqtt_puback_fail"] += 1
                print(
                    f"[F5-PUB-ERROR] key={item.msg_key} "
                    f"exception={exc}; keep FIFO head"
                )
                await asyncio.sleep(1)
                continue

            if info.rc != mqtt.MQTT_ERR_SUCCESS:
                self.stats["mqtt_puback_fail"] += 1
                print(
                    f"[F5-PUB-ERROR] key={item.msg_key} "
                    f"rc={info.rc}; keep FIFO head and retry"
                )
                await asyncio.sleep(1)
                continue

            item.mid = info.mid
            self.inflight_by_mid[info.mid] = item

            print(
                f"[F5-PUB-SUBMIT] key={item.msg_key} "
                f"mid={info.mid} t_pub_submit={t_submit}"
            )

            try:
                await asyncio.wait_for(
                    item.puback_event.wait(),
                    timeout=MQTT_PUBACK_TIMEOUT_S,
                )
            except asyncio.TimeoutError:
                self.inflight_by_mid.pop(info.mid, None)
                item.mid = None
                self.stats["mqtt_puback_fail"] += 1
                print(
                    f"[F5-PUBACK-TIMEOUT] key={item.msg_key}; "
                    f"keep FIFO head and retry"
                )
                await asyncio.sleep(1)
                continue

            if not item.puback_ok:
                item.mid = None
                self.stats["mqtt_puback_fail"] += 1
                print(
                    f"[F5-PUBACK-FAIL] key={item.msg_key}; "
                    f"retained in FIFO"
                )
                await asyncio.sleep(1)
                continue

            async with self.queue_lock:
                if self.queue and self.queue[0] is item:
                    self.queue.popleft()
                else:
                    try:
                        self.queue.remove(item)
                    except ValueError:
                        pass
                q_after = len(self.queue)

            t_ack = item.t_puback_ms or now_ms()
            self.stats["mqtt_puback_ok"] += 1

            self._append_csv([
                iso_now(),
                item.msg_key,
                item.payload_obj.get("run", ""),
                item.payload_obj.get("dev", ""),
                item.payload_obj.get("boot", 0),
                item.payload_obj.get("seq", 0),
                item.payload_obj.get("ts", 0),
                item.payload_obj.get("v", 0),
                item.t_accept_ms,
                t_submit,
                t_ack,
                t_submit - item.t_accept_ms,
                t_ack - t_submit,
                q_after,
                item.mqtt_topic,
                "puback_popped",
            ])

            print(
                f"[F5-PUBACK] key={item.msg_key} "
                f"t_accept={item.t_accept_ms} "
                f"t_pub_submit={t_submit} "
                f"t_puback={t_ack} "
                f"q_after={q_after} -> POPPED"
            )

    # --------------------------------------------------------
    # MQTT COMMAND ACK
    # --------------------------------------------------------

    async def publish_command_ack(
        self,
        payload: str,
        ack_topic: str = MQTT_COMMAND_ACK_TOPIC,
    ):
        if not self.mqtt_connected.is_set():
            raise ConnectionError(
                "MQTT is disconnected; cannot publish command ACK"
            )

        info = self.mqttc.publish(
            ack_topic,
            payload=payload,
            qos=1,
            retain=False,
        )

        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(
                f"MQTT ACK publish failed rc={info.rc}"
            )

        start = time.monotonic()
        while not info.is_published():
            if time.monotonic() - start > MQTT_COMMAND_ACK_TIMEOUT_S:
                raise TimeoutError("MQTT command ACK PUBACK timeout")

            if not self.mqtt_connected.is_set():
                raise ConnectionError(
                    "MQTT disconnected while waiting for command ACK PUBACK"
                )

            await asyncio.sleep(0.05)

    # --------------------------------------------------------
    # COMMAND WORKER: MQTT -> CoAP -> MQTT ACK
    # --------------------------------------------------------

    async def command_worker(self):
        while True:
            cmd_type, dev, cmd, source_topic = (
                await self.command_queue.get()
            )

            esp_ip = self.device_ips.get(dev, DEFAULT_ESP32_IP)

            try:
                # Flow C: LED actuator command
                if cmd_type == "led":
                    cmd_id = cmd["cmd_id"]

                    print(
                        f"[CMD-COAP-SEND] type=LED "
                        f"cmd_id={cmd_id} ip={esp_ip}"
                    )

                    result = await send_led_command(
                        esp_ip=esp_ip,
                        cmd_id=cmd_id,
                        ver=cmd["ver"],
                        led=cmd["led"],
                        ttl_ms=cmd["ttl_ms"],
                        ts_ms=cmd["ts"],
                    )

                    if result.get("ok"):
                        try:
                            result_payload = json.loads(
                                result.get("response", "{}")
                            )
                            if not isinstance(result_payload, dict):
                                result_payload = {
                                    "status": "bad_response"
                                }
                        except (json.JSONDecodeError, TypeError):
                            result_payload = {
                                "status": "bad_response"
                            }

                        result_payload.setdefault("cmd_id", cmd_id)
                        result_payload.setdefault("ver", cmd["ver"])
                        result_payload.setdefault("led", cmd["led"])
                        result_payload["gateway_coap_code"] = (
                            result.get("coap_code")
                        )
                        result_payload["gateway_rtt_ms"] = (
                            result.get("rtt_ms")
                        )
                    else:
                        result_payload = {
                            "cmd_id": cmd_id,
                            "ver": cmd["ver"],
                            "led": cmd["led"],
                            "status": "gateway_error",
                            "error": result.get(
                                "error", "CoAP request failed"
                            ),
                            "t_applied": 0,
                        }

                    ack_topic = MQTT_COMMAND_ACK_TOPIC

                # Remote mode command: CON / NON
                elif cmd_type == "mode":
                    mode = cmd["mode"]

                    print(
                        f"[MODE-COAP-SEND] mode={mode} ip={esp_ip}"
                    )

                    result = await send_mode_command(
                        esp_ip=esp_ip,
                        mode=mode,
                        run_id=cmd.get("run_id"),
                        reset_seq=cmd.get("reset_seq", False),
                    )

                    if result.get("ok"):
                        esp_response = result.get("response", {})

                        # Preserve the actual ESP32 response. The HTTP-like
                        # CoAP success code alone does not prove the firmware
                        # accepted the requested mode.
                        accepted = (
                            esp_response.get("status") == "ok"
                            or esp_response.get("ok") is True
                            or esp_response.get("accepted") is True
                        )

                        result_payload = {
                            "mode": mode,
                            "run_id": cmd.get("run_id"),
                            "reset_seq": cmd.get("reset_seq", False),
                            "status": (
                                "accepted_by_esp32"
                                if accepted
                                else "coap_response_received"
                            ),
                            "gateway_coap_code": result.get("coap_code"),
                            "gateway_rtt_ms": result.get("rtt_ms"),
                            "esp32_response": esp_response,
                        }
                    else:
                        result_payload = {
                            "mode": mode,
                            "run_id": cmd.get("run_id"),
                            "reset_seq": cmd.get("reset_seq", False),
                            "status": "gateway_error",
                            "error": result.get(
                                "error", "CoAP request failed"
                            ),
                        }

                    ack_topic = MQTT_MODE_ACK_TOPIC

                # Sampler control: STOP / START
                elif cmd_type == "run":
                    action = cmd["action"]

                    print(
                        f"[RUN-COAP-SEND] action={action} ip={esp_ip}"
                    )

                    result = await send_run_command(
                        esp_ip=esp_ip,
                        action=action,
                    )

                    esp_response = result.get("response", {})
                    expected_status = (
                        "stopped" if action == "STOP" else "started"
                    )

                    accepted = (
                        result.get("ok")
                        and isinstance(esp_response, dict)
                        and esp_response.get("status") == expected_status
                    )

                    if accepted:
                        status = "accepted_by_esp32"
                    elif result.get("ok"):
                        status = "coap_response_received"
                    else:
                        status = "gateway_error"

                    result_payload = {
                        "action": action,
                        "status": status,
                        "gateway_coap_code": result.get("coap_code"),
                        "gateway_rtt_ms": result.get("rtt_ms"),
                        "esp32_response": esp_response,
                    }
                    if result.get("error"):
                        result_payload["error"] = result["error"]

                    ack_topic = MQTT_CONTROL_ACK_TOPIC

                else:
                    raise ValueError(
                        f"unsupported command type: {cmd_type}"
                    )

                ack_json = json.dumps(
                    result_payload,
                    separators=(",", ":"),
                )

                await self.publish_command_ack(
                    ack_json,
                    ack_topic=ack_topic,
                )

                if result.get("ok"):
                    self.stats["cmd_ok"] += 1
                else:
                    self.stats["cmd_fail"] += 1

                print(
                    f"[CMD-ACK-PUBACK] topic={ack_topic} "
                    f"payload={ack_json}"
                )

            except Exception as exc:
                self.stats["cmd_fail"] += 1
                print(
                    f"[CMD-ERROR] type={cmd_type} "
                    f"topic={source_topic} error={exc}"
                )

            finally:
                self.command_queue.task_done()


# ============================================================
# COAP TELEMETRY RESOURCE
# ============================================================

class TelemetryResource(resource.Resource):

    def __init__(self, bridge: GatewayBridge):
        super().__init__()
        self.bridge = bridge

    async def render_post(self, request: Message) -> Message:
        self.bridge.stats["coap_rx"] += 1

        peer_ip = (
            request.remote.sockaddr[0]
            if request.remote and request.remote.sockaddr
            else "unknown"
        )

        mid = request.mid
        is_con = request.mtype == Type.CON

        cached = self.bridge.get_cached_con_response(
            peer_ip, mid, is_con
        )

        if cached is not None:
            self.bridge.stats["coap_dup_mid"] += 1
            print(
                f"[F5-DUP-CON] peer={peer_ip} "
                f"mid={mid} -> cached response"
            )
            return Message(code=cached[0], payload=cached[1])

        try:
            obj = json_object_from_bytes(request.payload)

            required = ("run", "dev", "boot", "seq", "ts", "v")
            if not all(key in obj for key in required):
                raise ValueError("missing telemetry fields")

            if str(obj["dev"]) != COAP_DEVICE_ID:
                raise ValueError(f"unexpected device: {obj['dev']}")

            if not isinstance(obj["run"], str) or not obj["run"].strip():
                raise ValueError("run must be a non-empty string")

            for key in ("boot", "seq", "ts"):
                if not is_int(obj[key]):
                    raise ValueError(f"{key} must be an integer")

            if obj["boot"] < 0 or obj["seq"] < 0 or obj["ts"] < 0:
                raise ValueError(
                    "boot, seq and ts must be non-negative"
                )

            if isinstance(obj["v"], bool) or not isinstance(
                obj["v"], (int, float)
            ):
                raise ValueError("v must be numeric")

        except Exception as exc:
            return Message(
                code=Code.BAD_REQUEST,
                payload=json.dumps(
                    {"error": str(exc)}
                ).encode("utf-8"),
            )

        try:
            code, body = await self.bridge.accept_to_fifo(
                obj,
                request.payload,
                peer_ip,
            )
        except Exception as exc:
            return Message(
                code=Code.BAD_REQUEST,
                payload=json.dumps(
                    {"error": str(exc)}
                ).encode("utf-8"),
            )

        self.bridge.remember_con_response(
            peer_ip, mid, is_con, code, body
        )

        return Message(code=code, payload=body)


# ============================================================
# COAP CLIENT: LED COMMAND
# ============================================================

async def send_led_command(
    esp_ip: str,
    cmd_id: str,
    ver: int,
    led: int,
    ttl_ms: int = 5000,
    ts_ms: Optional[int] = None,
) -> dict:
    ctx = None
    uri = None

    try:
        target_ip = normalize_ip_for_uri(esp_ip)
        uri_host = f"[{target_ip}]" if ":" in target_ip else target_ip
        uri = f"coap://{uri_host}:{COAP_PORT}/actuator/led"

        payload_obj = {
            "cmd_id": cmd_id,
            "ver": int(ver),
            "ts": int(ts_ms if ts_ms is not None else now_ms()),
            "ttl_ms": int(ttl_ms),
            "led": int(led),
        }

        ctx = await aiocoap.Context.create_client_context()

        req = Message(
            code=Code.PUT,
            mtype=Type.CON,
            uri=uri,
            payload=json.dumps(
                payload_obj,
                separators=(",", ":"),
            ).encode("utf-8"),
        )

        t0 = now_ms()
        resp = await asyncio.wait_for(
            ctx.request(req).response,
            timeout=COAP_COMMAND_TIMEOUT_S,
        )
        t1 = now_ms()

        return {
            "ok": resp.code == Code.CHANGED,
            "uri": uri,
            "coap_code": str(resp.code),
            "rtt_ms": t1 - t0,
            "request": payload_obj,
            "response": resp.payload.decode(
                "utf-8", errors="replace"
            ),
        }

    except Exception as exc:
        return {
            "ok": False,
            "uri": uri,
            "error": str(exc),
        }

    finally:
        if ctx is not None:
            try:
                await ctx.shutdown()
            except Exception:
                pass


# ============================================================
# COAP CLIENT: MODE COMMAND
# ============================================================

async def send_mode_command(
    esp_ip: str,
    mode: str,
    run_id: Optional[str] = None,
    reset_seq: bool = False,
) -> dict:
    ctx = None
    uri = None

    try:
        mode = mode.strip().upper()
        if mode not in ("CON", "NON"):
            raise ValueError("mode must be CON or NON")

        target_ip = normalize_ip_for_uri(esp_ip)
        uri_host = f"[{target_ip}]" if ":" in target_ip else target_ip
        uri = f"coap://{uri_host}:{COAP_PORT}/control/mode"

        payload_obj = {"mode": mode}
        if run_id is not None:
            payload_obj["run_id"] = run_id
        if reset_seq:
            payload_obj["reset_seq"] = True

        ctx = await aiocoap.Context.create_client_context()

        req = Message(
            code=Code.PUT,
            mtype=Type.CON,
            uri=uri,
            payload=json.dumps(
                payload_obj,
                separators=(",", ":"),
            ).encode("utf-8"),
        )

        t0 = now_ms()
        resp = await asyncio.wait_for(
            ctx.request(req).response,
            timeout=COAP_COMMAND_TIMEOUT_S,
        )
        t1 = now_ms()

        response_text = resp.payload.decode(
            "utf-8", errors="replace"
        )

        try:
            response_obj = json.loads(response_text)
            if not isinstance(response_obj, dict):
                response_obj = {"response": response_text}
        except json.JSONDecodeError:
            response_obj = {"response": response_text}

        return {
            "ok": resp.code == Code.CHANGED,
            "mode": mode,
            "run_id": run_id,
            "reset_seq": reset_seq,
            "uri": uri,
            "coap_code": str(resp.code),
            "rtt_ms": t1 - t0,
            "response": response_obj,
        }

    except Exception as exc:
        return {
            "ok": False,
            "mode": mode,
            "uri": uri,
            "error": str(exc),
        }

    finally:
        if ctx is not None:
            try:
                await ctx.shutdown()
            except Exception:
                pass


# ============================================================
# COAP CLIENT: SAMPLER STOP / START COMMAND
# ============================================================

async def send_run_command(esp_ip: str, action: str) -> dict:
    ctx = None
    uri = None

    try:
        action = action.strip().upper()
        if action not in ("STOP", "START"):
            raise ValueError("action must be STOP or START")

        target_ip = normalize_ip_for_uri(esp_ip)
        uri_host = f"[{target_ip}]" if ":" in target_ip else target_ip
        uri = f"coap://{uri_host}:{COAP_PORT}/control/run"

        payload_obj = {"action": action}
        ctx = await aiocoap.Context.create_client_context()

        req = Message(
            code=Code.PUT,
            mtype=Type.CON,
            uri=uri,
            payload=json.dumps(
                payload_obj,
                separators=(",", ":"),
            ).encode("utf-8"),
        )

        t0 = now_ms()
        resp = await asyncio.wait_for(
            ctx.request(req).response,
            timeout=COAP_COMMAND_TIMEOUT_S,
        )
        t1 = now_ms()

        response_text = resp.payload.decode(
            "utf-8", errors="replace"
        )
        try:
            response_obj = json.loads(response_text)
            if not isinstance(response_obj, dict):
                response_obj = {"response": response_text}
        except json.JSONDecodeError:
            response_obj = {"response": response_text}

        return {
            "ok": resp.code == Code.CHANGED,
            "action": action,
            "uri": uri,
            "coap_code": str(resp.code),
            "rtt_ms": t1 - t0,
            "response": response_obj,
        }

    except Exception as exc:
        return {
            "ok": False,
            "action": action,
            "uri": uri,
            "error": str(exc),
            "response": {},
        }

    finally:
        if ctx is not None:
            try:
                await ctx.shutdown()
            except Exception:
                pass


# ============================================================
# OPTIONAL: QUERY ESP32 TIME
# ============================================================

async def query_esp_time(esp_ip: str) -> dict:
    ctx = await aiocoap.Context.create_client_context()

    try:
        target_ip = normalize_ip_for_uri(esp_ip)
        uri_host = f"[{target_ip}]" if ":" in target_ip else target_ip
        uri = f"coap://{uri_host}:{COAP_PORT}/time"

        req = Message(
            code=Code.GET,
            mtype=Type.CON,
            uri=uri,
        )

        t0 = now_ms()
        resp = await asyncio.wait_for(
            ctx.request(req).response,
            timeout=10.0,
        )
        t1 = now_ms()

        data = json_object_from_bytes(resp.payload)
        t_esp = int(data["t_esp_ms"])

        return {
            "ok": resp.code == Code.CONTENT,
            "t_esp_ms": t_esp,
            "t_gw_mid_ms": (t0 + t1) // 2,
            "offset_esp_minus_gw_ms": (
                t_esp - (t0 + t1) // 2
            ),
            "rtt_ms": t1 - t0,
        }

    except Exception as exc:
        return {"ok": False, "error": str(exc)}

    finally:
        await ctx.shutdown()


# ============================================================
# PERIODIC STATISTICS
# ============================================================

async def stats_printer(bridge: GatewayBridge):
    while True:
        await asyncio.sleep(10)

        async with bridge.queue_lock:
            q_cur = len(bridge.queue)

        print(
            f"[GW-STATS] "
            f"q_cur={q_cur} "
            f"max_q={bridge.stats['gw_max_q']} "
            f"evicted={bridge.stats['gw_evicted_oldest']} "
            f"coap_rx={bridge.stats['coap_rx']} "
            f"dup_mid={bridge.stats['coap_dup_mid']} "
            f"enq={bridge.stats['gw_enqueued']} "
            f"puback_ok={bridge.stats['mqtt_puback_ok']} "
            f"puback_fail={bridge.stats['mqtt_puback_fail']} "
            f"cmd_rx={bridge.stats['cmd_rx']} "
            f"cmd_ok={bridge.stats['cmd_ok']} "
            f"cmd_fail={bridge.stats['cmd_fail']}"
        )


# ============================================================
# MAIN
# ============================================================

async def main():
    loop = asyncio.get_running_loop()
    bridge = GatewayBridge(loop)
    bridge.start_mqtt()

    root = resource.Site()
    root.add_resource(["telemetry"], TelemetryResource(bridge))

    print(
        f"[GW-BOOT] CoAP "
        f"coap://{COAP_BIND_IP}:{COAP_PORT}/telemetry"
    )
    print(
        f"[GW-BOOT] MQTT broker="
        f"{MQTT_HOST}:{MQTT_PORT} group={MQTT_GROUP_ID}"
    )
    print(
        f"[GW-BOOT] telemetry topic="
        f"{MQTT_TELEMETRY_TOPIC_FMT}"
    )
    print(f"[GW-BOOT] LED subscribe={MQTT_COMMAND_TOPIC}")
    print(f"[GW-BOOT] LED ACK={MQTT_COMMAND_ACK_TOPIC}")
    print(f"[GW-BOOT] MODE subscribe={MQTT_MODE_TOPIC}")
    print(f"[GW-BOOT] MODE ACK={MQTT_MODE_ACK_TOPIC}")
    print(f"[GW-BOOT] CONTROL subscribe={MQTT_CONTROL_TOPIC}")
    print(f"[GW-BOOT] CONTROL ACK={MQTT_CONTROL_ACK_TOPIC}")
    print(f"[GW-BOOT] CoAP run endpoint=/control/run (STOP/START)")
    print(f"[GW-BOOT] ESP32-2 fallback IP={DEFAULT_ESP32_IP}")

    coap_ctx = await aiocoap.Context.create_server_context(
        root,
        bind=(COAP_BIND_IP, COAP_PORT),
    )

    mon_task = asyncio.create_task(stats_printer(bridge))

    try:
        await asyncio.get_running_loop().create_future()

    finally:
        mon_task.cancel()

        if bridge.telemetry_worker_task:
            bridge.telemetry_worker_task.cancel()

        if bridge.command_worker_task:
            bridge.command_worker_task.cancel()

        await coap_ctx.shutdown()
        bridge.stop_mqtt()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[GW-STOP] Bridge stopped by user")
