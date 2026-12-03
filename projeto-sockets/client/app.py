import streamlit as st
import os
import time
import uuid
import datetime
import pandas as pd
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeoutError


# Importa as classes do Protobuf geradas no momento do build
import messages_pb2 # pyright: ignore[reportMissingImports]
from city_map import (
    CAMERA_PRESETS,
    DISTRICTS,
    FAMILY_META,
    build_city_deck,
    build_reference_fleet,
    enrich_devices_for_map,
    extract_selected_device_id,
    get_district,
)
from dashboard_helpers import (
    aggregate_device_metric_snapshot,
    assess_analytics_value,
    build_history_chart,
    build_history_frame,
    format_utc_timestamp,
)
from gateway_transport import GatewayTcpClient, TcpRequestResult, _GATEWAY_UNAVAILABLE_CODES
from metric_catalog import DEVICE_METRICS_MAP, METRIC_ICONS, METRIC_OPTIONS, METRIC_UNITS

# ====================================================================
# CONFIGURAÇÕES DE REDE E TRANSPORTE TCP
# ====================================================================

GATEWAY_HOST = os.getenv("GATEWAY_HOST", "gateway")
GATEWAY_PORT = int(os.getenv("GATEWAY_PORT", "5001"))

# TTL do cache de status do gateway (segundos)
# Evita probe TCP bloqueante a cada rerender do Streamlit.
_GW_STATUS_TTL = 10.0
_REQUEST_WORKERS = 4
_FAST_RESPONSE_WAIT_SECS = 0.45


def _format_transport_error(
    result: "TcpRequestResult",
    action: str,
    *,
    requires_gateway_db: bool = False,
) -> str:
    detail = result.error_message or "Falha de transporte sem detalhe adicional."

    if result.error_code in _GATEWAY_UNAVAILABLE_CODES:
        db_note = ""
        if requires_gateway_db:
            db_note = (
                " As consultas dependem do banco de dados servido pelo Gateway, "
                "então nenhum dado histórico pode ser recuperado enquanto ele estiver offline."
            )

        return (
            f"Gateway indisponível na rede. Não foi possível {action}."
            f"{db_note} Verifique se `{GATEWAY_HOST}:{GATEWAY_PORT}` está online e tente novamente. "
            f"Detalhe técnico: {detail}"
        )

    if result.error_code:
        return f"Não foi possível {action}. {result.error_code}: {detail}"

    return f"Não foi possível {action}. {detail}"

def get_gateway_client() -> GatewayTcpClient:
    if "gateway_tcp_client" not in st.session_state:
        st.session_state.gateway_tcp_client = GatewayTcpClient(GATEWAY_HOST, GATEWAY_PORT)
    return st.session_state.gateway_tcp_client


def get_request_executor() -> ThreadPoolExecutor:
    if "tcp_request_executor" not in st.session_state:
        st.session_state.tcp_request_executor = ThreadPoolExecutor(max_workers=_REQUEST_WORKERS)
    return st.session_state.tcp_request_executor


def prepare_request_metadata(request: messages_pb2.ClientRequest) -> None:
    """Preenche o envelope na thread do Streamlit antes de delegar o socket."""
    now = int(time.time())
    if not request.message_id:
        request.message_id = f"REQ-{uuid.uuid4().hex}"
    if request.timestamp <= 0:
        request.timestamp = now

    if request.type == messages_pb2.REQUEST_TYPE_SEND_COMMAND:
        command = request.command_payload
        if command.timestamp <= 0:
            command.timestamp = now
        if not command.target_device_id:
            command.target_device_id = request.target_device_id


def submit_tcp_request(task_key: str, request: messages_pb2.ClientRequest, context: dict) -> None:
    prepare_request_metadata(request)
    client = get_gateway_client()
    executor = get_request_executor()
    st.session_state[task_key] = {
        "future": executor.submit(client.request, request),
        "context": context,
        "started_at": time.time(),
    }


def is_tcp_task_pending(task_key: str) -> bool:
    task = st.session_state.get(task_key)
    return bool(task and not task["future"].done())


def remember_gateway_transport_state(result: TcpRequestResult) -> None:
    if result.response is not None:
        st.session_state.gw_status = True
        st.session_state.gw_last_check = time.time()
    elif result.error_code in _GATEWAY_UNAVAILABLE_CODES:
        st.session_state.gw_status = False
        st.session_state.gw_last_check = time.time()


def consume_tcp_task(task_key: str, label: str) -> tuple[TcpRequestResult, dict] | None:
    task = st.session_state.get(task_key)
    if not task:
        return None

    future = task["future"]
    if not future.done():
        try:
            result = future.result(timeout=_FAST_RESPONSE_WAIT_SECS)
        except FutureTimeoutError:
            elapsed = time.time() - task["started_at"]
            st.info(f"{label} em andamento há {elapsed:.1f}s. A interface segue disponível.")
            if st.button(f"Verificar {label}", key=f"{task_key}_poll"):
                st.rerun()
            return None
    else:
        result = future.result()

    remember_gateway_transport_state(result)
    context = task["context"]
    del st.session_state[task_key]
    return result, context


def send_tcp_request_result(request: messages_pb2.ClientRequest) -> TcpRequestResult:
    """Completa metadados obrigatórios antes de atravessar a fronteira TCP."""
    prepare_request_metadata(request)
    return get_gateway_client().request(request)


def send_tcp_request(request: messages_pb2.ClientRequest) -> messages_pb2.ClientResponse | None:
    """Compatibilidade para chamadas síncronas existentes, agora com erro classificado."""
    result = send_tcp_request_result(request)
    if result.response is not None:
        return result.response

    if result.error_message:
        st.error(_format_transport_error(result, "enviar requisição ao Gateway"))
    return None


def _device_to_dict(d) -> dict:
    """ Converte DeviceInfo protobuf para dict Python simples.
    Armazenar dicts em session_state evita mutação de objetos protobuf e elimina
    dependência de ciclo de vida do GC sobre mensagens filho de `resp`.
    """
    return {
        "device_id":          d.device_id,
        "type":               int(d.type),
        "status":             int(d.status),
        "ip_address":         d.ip_address,
        "control_port":       int(d.control_port),
        "is_controllable":    bool(d.is_controllable),
        "last_seen_timestamp": int(d.last_seen_timestamp),
    }

def check_gateway_status() -> bool:
    """Atesta a vitalidade do Gateway reaproveitando o canal TCP persistente."""
    client = get_gateway_client()
    if client.is_busy:
        return st.session_state.get("gw_status", False)

    result = client.ensure_connected()
    return result.transport_ok

def infer_sector_from_device_id(device_id: str) -> str:
    """Realiza análise em substring para mapear IDs heterogêneos aos setores físicos."""
    sector_map = {
        "pici": "Pici",
        "benfica": "Benfica",
        "porangabussu": "Porangabussu",
        "centro": "Centro",
        "campus": "Campus",
        "hospital": "Hospital",
    }
    
    # Busca relaxada para não quebrar com nomes como "CameraPici01"
    for slug, label in sector_map.items():
        if slug in device_id.lower():
            return label
    return "N/A"

# ====================================================================
# MAPAS DE CONFIGURAÇÃO DE DOMÍNIO
# ====================================================================

TYPE_MAP = {
    messages_pb2.DEVICE_TYPE_TRAFFIC_LIGHT: "🚦 Semáforo",
    messages_pb2.DEVICE_TYPE_LAMP_POST: "💡 Poste Inteligente",
    messages_pb2.DEVICE_TYPE_WEATHER_STATION: "🌦️ Estação Met.",
    messages_pb2.DEVICE_TYPE_CAMERA: "📹 Câmera de Tráfego",
    messages_pb2.DEVICE_TYPE_AIR_QUALITY: "💨 Qualidade do Ar",
    messages_pb2.DEVICE_TYPE_PARKING_SENSOR: "🅿️ Estacionamento Inteligente",
    messages_pb2.DEVICE_TYPE_WATER_SENSOR: "🚰 Água e Saneamento (Rust)",
    messages_pb2.DEVICE_TYPE_WASTE_SENSOR: "🗑️ Lixeira Inteligente (TypeScript)",
}

STATUS_MAP = {
    messages_pb2.STATUS_ON: "🟢 ONLINE",
    messages_pb2.STATUS_OFF: "⚪ OFFLINE",
    messages_pb2.STATUS_ERROR: "🔴 FALHA"
}

# ====================================================================
# INICIALIZAÇÃO DA INTERFACE STREAMLIT
# ====================================================================

st.set_page_config(
    page_title="Smart City Analytics Client",
    page_icon="🏙️",
    layout="wide",
    initial_sidebar_state="expanded"
)

st.title("🏙️ Centro de Controle Analítico - Smart City")
st.markdown("Monitoramento distribuído, controle operacional e agregação estatística via Sockets TCP/Protobuf.")

# ====================================================================
# GERENCIAMENTO DE ESTADO EM MEMÓRIA
# ====================================================================

if 'device_history' not in st.session_state:
    st.session_state.device_history = []
if 'command_history' not in st.session_state:
    st.session_state.command_history = []
if 'last_cmd_result' not in st.session_state:
    st.session_state.last_cmd_result = None
if 'selected_device_id' not in st.session_state:
    st.session_state.selected_device_id = None
# Cache de status do gateway com TTL
if 'gw_last_check' not in st.session_state:
    st.session_state.gw_last_check = 0.0
if 'gw_status' not in st.session_state:
    st.session_state.gw_status = False
#  Mensagem da última sincronização de topologia (Aba 1)
if 'last_list_msg' not in st.session_state:
    st.session_state.last_list_msg = None
#  Resultado da última query OLAP (Aba 3)
if 'olap_result' not in st.session_state:
    st.session_state.olap_result = None
if 'olap_context' not in st.session_state:
    st.session_state.olap_context = None
if 'olap_error' not in st.session_state:
    st.session_state.olap_error = None
#  Resultado da última inspeção individual (Aba 4)
if 'inspection_result' not in st.session_state:
    st.session_state.inspection_result = None
if 'inspection_context' not in st.session_state:
    st.session_state.inspection_context = None
if 'inspection_error' not in st.session_state:
    st.session_state.inspection_error = None
#  Estado do Gêmeo Digital 2.5D (Nova Fortaleza)
if 'reference_fleet' not in st.session_state:
    st.session_state.reference_fleet = build_reference_fleet()
if 'map_view_state' not in st.session_state:
    st.session_state.map_view_state = dict(CAMERA_PRESETS["🏙️ Visão Geral (Nova Fortaleza)"])
if 'map_active_preset' not in st.session_state:
    st.session_state.map_active_preset = "🏙️ Visão Geral (Nova Fortaleza)"
if 'last_pydeck_clicked_id' not in st.session_state:
    st.session_state.last_pydeck_clicked_id = None
if 'map_metric_overlay' not in st.session_state:
    st.session_state.map_metric_overlay = None
if 'map_metric_meta' not in st.session_state:
    st.session_state.map_metric_meta = None
if 'map_status_banner' not in st.session_state:
    st.session_state.map_status_banner = None
if 'map_QuickSeries' not in st.session_state:
    st.session_state.map_QuickSeries = None

# ====================================================================
# SIDEBAR
# ====================================================================

with st.sidebar:
    st.subheader("📊 Status do Sistema")
    col1, col2, col3 = st.columns(3)

    # Probe TCP só executado quando o cache expirar (TTL = 10s).
    if time.time() - st.session_state.gw_last_check > _GW_STATUS_TTL:
        st.session_state.gw_status = check_gateway_status()
        st.session_state.gw_last_check = time.time()

    gateway_status = "🟢 Ativo" if st.session_state.gw_status else "🔴 Inativo"
    col1.metric("Hub de acesso", gateway_status,
                help="Disponibilidade do canal TCP; as requisições verificam o gateway interno.")

    sensor_count = len(st.session_state.device_history) if st.session_state.device_history else "N/A"
    col2.metric("Sensores", sensor_count, help="Atualizar na aba Descoberta")
    col3.metric("Hora UTC", datetime.datetime.now(datetime.timezone.utc).strftime('%H:%M:%S'))
    st.markdown("---")
    st.info("💡 Selecione uma aba para iniciar operações na rede.")

st.divider()

tab_map, tab1, tab2, tab3, tab4 = st.tabs([
    "🗺️ Mapa 2.5D (Nova Fortaleza)",
    "📡 Fontes de Dados (Descoberta)", 
    "⚙️ Painel de Atuação (Controle)", 
    "📊 Consultas Analíticas (OLAP)",
    "🔍 Inspeção Individual (Sensor)"
])

# --------------------------------------------------------------------
# ABA 0: Gêmeo Digital 2.5D — Nova Fortaleza
# --------------------------------------------------------------------
with tab_map:
    is_live_fleet = bool(st.session_state.device_history)
    source_devices = (
        st.session_state.device_history
        if is_live_fleet
        else st.session_state.reference_fleet
    )

    # Consome sincronização disparada diretamente do mapa
    completed_map_sync = consume_tcp_task("map_sync_task", "Sincronização do mapa 2.5D")
    if completed_map_sync:
        sync_res, _ = completed_map_sync
        sync_resp = sync_res.response
        if sync_resp and sync_resp.success:
            st.session_state.device_history = [_device_to_dict(d) for d in sync_resp.devices]
            st.session_state.map_status_banner = (
                "success",
                f"✓ Gêmeo digital sincronizado com {len(sync_resp.devices)} sensor(es) reais do Gateway.",
            )
        elif sync_resp:
            st.session_state.map_status_banner = ("warning", f"⚠️ Gateway respondeu com alerta: {sync_resp.message}")
        else:
            st.session_state.map_status_banner = (
                "error",
                f"❌ {_format_transport_error(sync_res, 'sincronizar os sensores do mapa 2.5D')}",
            )
        st.rerun()

    # Consome projeção OLAP das colunas 2.5D
    completed_overlay = consume_tcp_task("map_overlay_task", "Projeção analítica 2.5D")
    if completed_overlay:
        ov_res, ov_ctx = completed_overlay
        if ov_res.response is not None and ov_res.response.success:
            snapshot = aggregate_device_metric_snapshot(ov_res.response.graph_points)
            st.session_state.map_metric_overlay = snapshot
            st.session_state.map_metric_meta = ov_ctx
            st.session_state.map_status_banner = (
                "success",
                f"✓ Métrica `{ov_ctx['key']}` projetada em {len(snapshot)} dispositivo(s) na malha 2.5D.",
            )
        elif ov_res.response is not None:
            st.session_state.map_status_banner = ("warning", f"⚠️ Sem amostras para projetar: {ov_res.response.message}")
        else:
            st.session_state.map_status_banner = (
                "error",
                f"❌ {_format_transport_error(ov_res, 'projetar leituras no mapa 2.5D', requires_gateway_db=True)}",
            )
        st.rerun()

    # Consome comando remoto enviado pelo inspetor lateral do mapa
    completed_map_cmd = consume_tcp_task("map_command_task", "Comando TCP pelo mapa")
    if completed_map_cmd:
        cmd_res, cmd_ctx = completed_map_cmd
        cmd_resp = cmd_res.response
        ts_label = datetime.datetime.now(datetime.timezone.utc).strftime("%H:%M:%S UTC")
        if cmd_resp:
            st.session_state.command_history.append({
                "timestamp": ts_label,
                "device": cmd_ctx["target_id"],
                "command_id": cmd_ctx["command_id"],
                "status": "✓ Aprovado" if cmd_resp.success else "✗ Recusado",
                "message": cmd_resp.message,
            })
            if cmd_resp.success:
                for dev in st.session_state.device_history:
                    if dev["device_id"] == cmd_ctx["target_id"]:
                        if cmd_ctx["update_status"]:
                            dev["status"] = cmd_ctx["target_status"]
                        dev["last_seen_timestamp"] = int(time.time())
                        break
                st.session_state.map_status_banner = ("success", f"✓ {cmd_resp.message}")
            else:
                st.session_state.map_status_banner = ("error", f"✗ {cmd_resp.message}")
        else:
            st.session_state.map_status_banner = (
                "error",
                f"❌ {_format_transport_error(cmd_res, 'atuar sobre o sensor selecionado')}",
            )
        st.rerun()

    # Consome série rápida individual do painel do mapa
    completed_quick_series = consume_tcp_task("map_series_task", "Série rápida do sensor")
    if completed_quick_series:
        qs_res, qs_ctx = completed_quick_series
        if qs_res.response is not None and qs_res.response.success:
            pts = [p for p in qs_res.response.graph_points if p.device_id == qs_ctx["device_id"]]
            st.session_state.map_QuickSeries = {
                "device_id": qs_ctx["device_id"],
                "metric": qs_ctx["metric"],
                "average": qs_res.response.analytics_result,
                "points": pts,
            }
        elif qs_res.response is not None:
            st.session_state.map_status_banner = ("warning", f"⚠️ {qs_res.response.message}")
        else:
            st.session_state.map_status_banner = (
                "error",
                f"❌ {_format_transport_error(qs_res, 'consultar série do sensor', requires_gateway_db=True)}",
            )
        st.rerun()

    hdr_left, hdr_right = st.columns([3, 1])
    with hdr_left:
        st.subheader("🗺️ Gêmeo Digital 2.5D — Nova Fortaleza")
        if is_live_fleet:
            st.caption(
                f"🟢 **Modo Ao Vivo:** exibindo **{len(source_devices)} dispositivos reais** registrados no Gateway. "
                "Clique em qualquer torre para inspecionar ou comandar via TCP; arraste com o botão direito (ou Ctrl) para girar em 3D."
            )
        else:
            st.caption(
                "🟡 **Modo Maquete Interativa:** exibindo a topologia de referência com **66 sensores** distribuídos nos 6 distritos inspirados em Fortaleza. "
                "Sincronize ao lado quando o Gateway estiver ativo para operar dados reais."
            )
    with hdr_right:
        if st.button(
            "🔄 Sincronizar com Gateway",
            type="primary",
            width="stretch",
            disabled=is_tcp_task_pending("map_sync_task"),
        ):
            sync_req = messages_pb2.ClientRequest()
            sync_req.type = messages_pb2.REQUEST_TYPE_LIST_DEVICES
            submit_tcp_request("map_sync_task", sync_req, {})
            st.rerun()

    if st.session_state.map_status_banner:
        b_kind, b_msg = st.session_state.map_status_banner
        b_col, b_close = st.columns([11, 1])
        with b_col:
            {"success": st.success, "warning": st.warning, "error": st.error, "info": st.info}[b_kind](b_msg)
        with b_close:
            if st.button("✕", key="close_map_banner"):
                st.session_state.map_status_banner = None
                st.rerun()

    # Barra de câmera, filtros e camadas 2.5D
    ctrl_c1, ctrl_c2, ctrl_c3, ctrl_c4 = st.columns([1.4, 1.2, 1.2, 1.2])
    with ctrl_c1:
        preset_choice = st.selectbox(
            "🎥 Enquadramento / Voo Rápido",
            options=list(CAMERA_PRESETS.keys()),
            index=list(CAMERA_PRESETS.keys()).index(st.session_state.map_active_preset),
        )
        if preset_choice != st.session_state.map_active_preset:
            st.session_state.map_active_preset = preset_choice
            st.session_state.map_view_state = dict(CAMERA_PRESETS[preset_choice])
            st.rerun()

    with ctrl_c2:
        district_options = [("Todos os distritos", "all")] + [
            (d.name, d.slug) for d in DISTRICTS.values()
        ]
        selected_district = st.selectbox(
            "📍 Distrito Urbano",
            options=district_options,
            format_func=lambda item: item[0],
        )[1]

    with ctrl_c3:
        family_options = [("Todas as 7 famílias", 0)] + [
            (f"{meta['icon']} {meta['label']} ({meta['language']})", dtype)
            for dtype, meta in FAMILY_META.items()
            if dtype != messages_pb2.DEVICE_TYPE_AIR_QUALITY
        ]
        selected_family = st.selectbox(
            "📡 Família de Sensor",
            options=family_options,
            format_func=lambda item: item[0],
        )[1]

    with ctrl_c4:
        status_filter = st.selectbox(
            "🚦 Filtro de Estado",
            options=[
                ("Todos os estados", 0),
                ("🟢 Somente ONLINE", messages_pb2.STATUS_ON),
                ("⚪ Somente OFFLINE", messages_pb2.STATUS_OFF),
                ("🔴 Somente FALHA", messages_pb2.STATUS_ERROR),
            ],
            format_func=lambda item: item[0],
        )[1]

    opt_c1, opt_c2, opt_c3, opt_c4, opt_c5, opt_c6 = st.columns([1, 1, 1, 1, 1.8, 1.1])
    dark_mode = opt_c1.toggle("🌙 Noite", value=True)
    show_buildings = opt_c2.toggle("🏢 Prédios 2.5D", value=True)
    show_hub_links = opt_c3.toggle("🔗 Arcos ao Hub", value=False)
    show_labels = opt_c4.toggle("🏷️ Bairros", value=True)

    overlay_choices = [("Altura padrão (Status/Família)", "")] + list(METRIC_OPTIONS)
    chosen_overlay = opt_c5.selectbox(
        "📊 Projeção Analítica nas Torres 2.5D",
        options=overlay_choices,
        format_func=lambda item: item[0],
        label_visibility="collapsed",
    )
    with opt_c6:
        if chosen_overlay[1] == "":
            if st.session_state.map_metric_overlay is not None:
                if st.button("Limpar Projeção", width="stretch"):
                    st.session_state.map_metric_overlay = None
                    st.session_state.map_metric_meta = None
                    st.rerun()
            else:
                st.caption("Projeção OLAP: desligada")
        else:
            if st.button(
                "Projetar 1h",
                width="stretch",
                disabled=is_tcp_task_pending("map_overlay_task"),
            ):
                ov_req = messages_pb2.ClientRequest()
                ov_req.type = messages_pb2.REQUEST_TYPE_ANALYTICS_QUERY
                ov_req.query_op = messages_pb2.OP_AVERAGE
                ov_req.query_metric = chosen_overlay[1]
                now_ts = int(time.time())
                ov_req.end_timestamp = now_ts
                ov_req.start_timestamp = now_ts - 3600
                submit_tcp_request("map_overlay_task", ov_req, {
                    "key": chosen_overlay[1],
                    "label": chosen_overlay[0],
                    "unit": METRIC_UNITS.get(chosen_overlay[1], ""),
                })
                st.rerun()

    # Filtra dispositivos visíveis mantendo posicionamento determinístico da frota completa
    overlay_meta = st.session_state.map_metric_meta or {}
    all_enriched = enrich_devices_for_map(
        source_devices,
        selected_device_id=st.session_state.get("map_selected_device_id"),
        metric_overlay=st.session_state.map_metric_overlay,
        metric_unit=overlay_meta.get("unit", ""),
        metric_label=overlay_meta.get("key", ""),
    )
    visible_rows = [
        row for row in all_enriched
        if (selected_district == "all" or row["district_slug"] == selected_district)
        and (selected_family == 0 or row["type"] == selected_family)
        and (status_filter == 0 or row["status"] == status_filter)
    ]

    col_canvas, col_inspector = st.columns([7, 4])

    # Renderiza o canvas Pydeck ANTES do painel lateral para capturar cliques sem conflito de estado
    with col_canvas:
        deck = build_city_deck(
            visible_rows,
            view_state=st.session_state.map_view_state,
            dark_mode=dark_mode,
            show_buildings=show_buildings,
            show_hub_links=show_hub_links,
            show_labels=show_labels,
        )
        deck_state = st.pydeck_chart(
            deck,
            width="stretch",
            height=560,
            on_select="rerun",
            selection_mode="single-object",
            key="nova_fortaleza_25d",
        )
        clicked_device_id = extract_selected_device_id(deck_state)
        if clicked_device_id and clicked_device_id != st.session_state.last_pydeck_clicked_id:
            st.session_state.last_pydeck_clicked_id = clicked_device_id
            st.session_state.map_selected_device_id = clicked_device_id
            st.session_state.tab4_selected_device_id = clicked_device_id
            clicked_obj = next((r for r in all_enriched if r["device_id"] == clicked_device_id), None)
            if clicked_obj and clicked_obj["is_controllable"]:
                st.session_state.selected_device_id = clicked_device_id
            st.rerun()

        st.caption(
            "🧭 **Legenda das Torres:** "
            "🌦️ Clima (C · Azul-Céu) · 💡 Postes (Lua · Âmbar) · 🚦 Semáforos (Java · Verde) · "
            "📹 Câmeras (Python · Violeta) · 🅿️ Vagas (Go · Azul) · 🚰 Água (Rust · Turquesa) · "
            "🗑️ Lixeiras (TS · Coral) · 🏛️ Anel Central = Paço Digital (Gateway & Hubs)."
        )

    with col_inspector:
        st.markdown("#### 🔍 Inspetor & Atuação do Nó")
        selectable_rows = visible_rows or all_enriched
        selectable_ids = [row["device_id"] for row in selectable_rows]

        if not selectable_ids:
            st.info("Nenhum sensor corresponde aos filtros selecionados.")
        else:
            if st.session_state.get("map_selected_device_id") not in selectable_ids:
                st.session_state.map_selected_device_id = selectable_ids[0]

            chosen_id = st.selectbox(
                "Nó Selecionado (clique no mapa ou escolha abaixo)",
                options=selectable_ids,
                key="map_selected_device_id",
            )
            focused = next(row for row in selectable_rows if row["device_id"] == chosen_id)
            district_info = get_district(focused["district_slug"])

            btn_fly, btn_reset = st.columns(2)
            if btn_fly.button("🎯 Focar Câmera", width="stretch"):
                st.session_state.map_view_state = {
                    "longitude": focused["lon"],
                    "latitude": focused["lat"],
                    "zoom": 15.25,
                    "pitch": 56.0,
                    "bearing": -15.0,
                }
                st.rerun()
            if btn_reset.button("🗺️ Visão Geral", width="stretch"):
                st.session_state.map_active_preset = "🏙️ Visão Geral (Nova Fortaleza)"
                st.session_state.map_view_state = dict(CAMERA_PRESETS["🏙️ Visão Geral (Nova Fortaleza)"])
                st.rerun()

            st.markdown(
                f"**{focused['family_label']}** (`{focused['language']}`)\n\n"
                f"- **Bairro:** {district_info.name} — *{district_info.subtitle}*\n"
                f"- **Estado:** `{STATUS_MAP.get(focused['status'], focused['status_text'])}`\n"
                f"- **Rede:** `{focused['endpoint']}`\n"
                f"- **Posição:** `{focused['lat']:.5f}, {focused['lon']:.5f}`\n"
                f"- **Projeção:** {focused['metric_display']}"
            )

            st.divider()
            if focused["is_controllable"]:
                st.markdown("**⚙️ Intervenção Direta no Dispositivo**")
                mc1, mc2 = st.columns(2)
                desired_on = mc1.toggle(
                    "Dispositivo Ativo (ON)",
                    value=(focused["status"] == messages_pb2.STATUS_ON),
                    key=f"map_toggle_{chosen_id}",
                )
                desired_freq = mc2.slider(
                    "Frequência (s)",
                    min_value=1,
                    max_value=60,
                    value=5,
                    key=f"map_freq_{chosen_id}",
                )
                target_status_enum = (
                    messages_pb2.STATUS_ON if desired_on else messages_pb2.STATUS_OFF
                )
                if is_live_fleet:
                    if st.button(
                        "⚡ Transmitir Comando TCP",
                        type="primary",
                        width="stretch",
                        disabled=is_tcp_task_pending("map_command_task"),
                    ):
                        cmd_req = messages_pb2.ClientRequest()
                        cmd_req.type = messages_pb2.REQUEST_TYPE_SEND_COMMAND
                        cmd_req.target_device_id = chosen_id
                        cmd_msg = cmd_req.command_payload
                        cmd_msg.command_id = f"MAP-{uuid.uuid4().hex[:6].upper()}"
                        cmd_msg.timestamp = int(time.time())
                        cmd_msg.target_device_id = chosen_id
                        cmd_msg.update_status = True
                        cmd_msg.target_status = target_status_enum
                        cmd_msg.update_frequency = True
                        cmd_msg.new_frequency_secs = int(desired_freq)
                        submit_tcp_request("map_command_task", cmd_req, {
                            "target_id": chosen_id,
                            "command_id": cmd_msg.command_id,
                            "update_status": True,
                            "target_status": target_status_enum,
                        })
                        st.rerun()
                else:
                    if st.button("🧪 Simular Estado na Maquete", width="stretch"):
                        for mock_dev in st.session_state.reference_fleet:
                            if mock_dev["device_id"] == chosen_id:
                                mock_dev["status"] = target_status_enum
                                break
                        st.session_state.map_status_banner = (
                            "info",
                            f"Maquete local atualizada: `{chosen_id}` → `{'ONLINE' if desired_on else 'OFFLINE'}`.",
                        )
                        st.rerun()
            else:
                st.caption("ℹ️ Este tipo de sensor transmite continuamente via UDP e não expõe porta TCP de atuação.")

            if is_live_fleet:
                st.divider()
                st.markdown("**📈 Leitura Recente do Nó (1h)**")
                node_metrics = DEVICE_METRICS_MAP.get(focused["type"], [focused["default_metric"]])
                q_col1, q_col2 = st.columns([2, 1])
                chosen_node_metric = q_col1.selectbox(
                    "Métrica",
                    options=node_metrics,
                    key=f"map_metric_sel_{chosen_id}",
                    label_visibility="collapsed",
                )
                if q_col2.button(
                    "Consultar",
                    width="stretch",
                    disabled=is_tcp_task_pending("map_series_task"),
                ):
                    s_req = messages_pb2.ClientRequest()
                    s_req.type = messages_pb2.REQUEST_TYPE_ANALYTICS_QUERY
                    s_req.query_op = messages_pb2.OP_AVERAGE
                    s_req.query_metric = chosen_node_metric
                    s_req.target_device_id = chosen_id
                    now_s = int(time.time())
                    s_req.end_timestamp = now_s
                    s_req.start_timestamp = now_s - 3600
                    submit_tcp_request("map_series_task", s_req, {
                        "device_id": chosen_id,
                        "metric": chosen_node_metric,
                    })
                    st.rerun()

                qs = st.session_state.map_QuickSeries
                if qs and qs["device_id"] == chosen_id:
                    qs_unit = METRIC_UNITS.get(qs["metric"], "")
                    st.metric(
                        f"Média 1h ({qs['metric']})",
                        f"{qs['average']:.2f} {qs_unit}".strip(),
                    )
                    if qs["points"]:
                        st.line_chart(build_history_chart(qs["points"]), width="stretch", height=180)

# --------------------------------------------------------------------
# ABA 1: Topologia de Descoberta
# --------------------------------------------------------------------
with tab1:
    st.subheader("📡 Nós Operacionais Registrados no Gateway")

    # Consome resultado de sincronização enviada em background.
    # O padrão submit→rerun→consume mantém a UI responsiva durante o I/O TCP.
    completed_list = consume_tcp_task("list_devices_task", "Sincronização de topologia")
    if completed_list:
        result, _ = completed_list
        resp = result.response
        if resp and resp.success:
            # Armazena como dicts Python — elimina mutação de objetos
            # protobuf e dependência do ciclo de vida de `resp` no GC.
            st.session_state.device_history = [_device_to_dict(d) for d in resp.devices]
            if not resp.devices:
                st.session_state.last_list_msg = ("info", "✓ Nenhum dispositivo descoberto pelo Gateway até o momento.")
            else:
                st.session_state.last_list_msg = ("success", f"✓ {len(resp.devices)} nó(s) identificado(s) com sucesso.")
        elif resp:
            st.session_state.last_list_msg = ("warning", f"⚠️ Alerta do Barramento: {resp.message}")
        else:
            st.session_state.last_list_msg = (
                "error",
                f"❌ {_format_transport_error(result, 'sincronizar a topologia')}",
            )
        st.rerun()

    if st.button("Atualizar Topologia de Rede", type="primary", width="stretch",
                 disabled=is_tcp_task_pending("list_devices_task")):
        req = messages_pb2.ClientRequest()
        req.type = messages_pb2.REQUEST_TYPE_LIST_DEVICES
        submit_tcp_request("list_devices_task", req, {})
        st.session_state.last_list_msg = None
        st.rerun()

    if st.session_state.last_list_msg:
        kind, msg = st.session_state.last_list_msg
        {"success": st.success, "warning": st.warning,
         "error": st.error, "info": st.info}[kind](msg)

    if st.session_state.device_history:
        device_data = []
        for d in st.session_state.device_history:
            #  Acesso via dict — os dados são agora dicts Python simples.
            device_data.append({
                "ID": d["device_id"],
                "Setor Geográfico": infer_sector_from_device_id(d["device_id"]),
                "Classe do Dispositivo": TYPE_MAP.get(d["type"], "Desconhecido"),
                "Status Atual": STATUS_MAP.get(d["status"], "Desconhecido"),
                "Ponto de Entrada": (
                    f"{d['ip_address']}:{d['control_port']}" if d["is_controllable"]
                    else f"{d['ip_address']} (Somente UDP)"
                ),
                    "Permite Controle": "✓ Sim" if d["is_controllable"] else "✗ Não",
                    "Último ACK (UTC)": format_utc_timestamp(d["last_seen_timestamp"])
                })

        df = pd.DataFrame(device_data)
        st.dataframe(df, width="stretch", hide_index=True)

        st.divider()
        col_graph, col_stats = st.columns([2, 1])

        with col_graph:
            status_counts = defaultdict(int)
            for d in st.session_state.device_history:
                status_label = STATUS_MAP.get(d["status"], "Desconhecido")
                status_counts[status_label] += 1

            if status_counts:
                st.bar_chart(pd.DataFrame([
                    {"Status da Frota": status, "Nós": count}
                    for status, count in status_counts.items()
                ]).set_index("Status da Frota"))

        with col_stats:
            st.metric("Total de Nós Indexados", len(st.session_state.device_history))
            online_count = sum(1 for d in st.session_state.device_history if d["status"] == messages_pb2.STATUS_ON)
            st.metric("Instâncias Operacionais (ONLINE)", online_count)
            controllable_count = sum(1 for d in st.session_state.device_history if d["is_controllable"])
            st.metric("Interfaces de Atuação Disponíveis", controllable_count)

# --------------------------------------------------------------------
# ABA 2: Comandos de Controle (RPC)
# --------------------------------------------------------------------
with tab2:
    st.subheader("⚙️ Console de Atuação Contextual")
    
    if not st.session_state.device_history:
        st.info("Topologia desconhecida. Sincronize a rede na aba 'Fontes de Dados'.")
    else:
        controllable_devices = [d for d in st.session_state.device_history if d["is_controllable"]]
        device_ids = [d["device_id"] for d in controllable_devices]
        
        if not device_ids:
            st.warning("Nenhum dispositivo controlável disponível. Sincronize a topologia primeiro.")
        else:
            col_sel, col_det = st.columns([1, 1])
            
            with col_sel:
                if st.session_state.selected_device_id not in device_ids and device_ids:
                    st.session_state.selected_device_id = device_ids[0]
                
                target_id = st.selectbox(
                    "Selecione o Nó Alvo de Atuação", 
                    options=device_ids,
                    key="selected_device_id"
                )
                
                selected_device = next((d for d in controllable_devices if d["device_id"] == target_id), None)
            
            if selected_device:
                with col_det:
                    st.markdown(f"""
                    **Tabela de Assinatura do Nó:**
                    - **Classificação:** `{TYPE_MAP.get(selected_device["type"], "Desconhecido")}`
                    - **Socket Escuta:** `{selected_device["ip_address"]}:{selected_device["control_port"]}`
                    - **Estado Local:** `{STATUS_MAP.get(selected_device["status"], "Desconhecido")}`
                    """)

                st.divider()
                
                if st.session_state.last_cmd_result:
                    c_msg, c_clr = st.columns([9, 1])
                    with c_msg:
                        res_type = st.session_state.last_cmd_result["type"]
                        msg = st.session_state.last_cmd_result["message"]
                        if res_type == "success": st.success(f"**Confirmação Positiva:** {msg}")
                        elif res_type == "error": st.error(f"**Falha de I/O:** {msg}")
                        elif res_type == "warning": st.warning(f"⚠️ {msg}")
                        elif res_type == "info": st.info(msg)
                    with c_clr:
                        if st.button("✕", key="clear_msg"):
                            st.session_state.last_cmd_result = None
                
                st.write(f"### Parâmetros de Intervenção: `{target_id}`")
                
                c1, c2 = st.columns(2)
                
                with c1:
                    alterar_status = st.checkbox("Engatilhar Mutação de Estado", value=False)
                    
                    if selected_device["type"] == messages_pb2.DEVICE_TYPE_TRAFFIC_LIGHT:
                        status_options = {
                            "Ativar controlador (ON)": messages_pb2.STATUS_ON,
                            "Desligar controlador (OFF)": messages_pb2.STATUS_OFF,
                        }
                    elif selected_device["type"] == messages_pb2.DEVICE_TYPE_LAMP_POST:
                        status_options = {
                            "Acender relé (ON)": messages_pb2.STATUS_ON,
                            "Cortar relé (OFF)": messages_pb2.STATUS_OFF,
                        }
                    elif selected_device["type"] == messages_pb2.DEVICE_TYPE_CAMERA:
                        status_options = {
                            "Gravar stream (ON)": messages_pb2.STATUS_ON,
                            "Pausar stream (OFF)": messages_pb2.STATUS_OFF,
                        }
                    elif selected_device["type"] == messages_pb2.DEVICE_TYPE_PARKING_SENSOR:
                        status_options = {
                            "Monitorar vagas (ON)": messages_pb2.STATUS_ON,
                            "Suspender monitoramento (OFF)": messages_pb2.STATUS_OFF,
                        }
                    elif selected_device["type"] == messages_pb2.DEVICE_TYPE_WATER_SENSOR:
                        status_options = {
                            "Monitorar rede hídrica (ON)": messages_pb2.STATUS_ON,
                            "Suspender telemetria hídrica (OFF)": messages_pb2.STATUS_OFF,
                        }
                    else:
                        status_options = {
                            "Ativar dispositivo (ON)": messages_pb2.STATUS_ON,
                            "Desativar dispositivo (OFF)": messages_pb2.STATUS_OFF,
                        }

                    novo_status_label = st.radio(
                        "Seletor de Estado Desejado",
                        list(status_options),
                        disabled=not alterar_status,
                    )
                
                with c2:
                    alterar_freq = st.checkbox("Substituir Relógio de Telemetria", value=False)
                    nova_freq = st.slider("Duty Cycle (Segundos/Datagrama)", 1, 60, 5, 
                                          help="Altera a agressividade com que o nó dispara pacotes UDP.", 
                                          disabled=not alterar_freq)

                    st.markdown("---")

                completed_command = consume_tcp_task("command_task", "Comando TCP")
                if completed_command:
                    result, context = completed_command
                    resp = result.response
                    ts = datetime.datetime.now().strftime('%H:%M:%S')

                    if resp:
                        st.session_state.command_history.append({
                            "timestamp": ts,
                            "device": context["target_id"],
                            "command_id": context["command_id"],
                            "status": "✓ Aprovado" if resp.success else "✗ Recusado",
                            "message": resp.message,
                        })

                        if resp.success:

                            for device in st.session_state.device_history:
                                if device["device_id"] == context["target_id"]:
                                    if context["update_status"]:
                                        device["status"] = context["target_status"]
                                    device["last_seen_timestamp"] = int(time.time())
                                    break

                            st.session_state.last_cmd_result = {"type": "success", "message": resp.message}
                        else:
                            st.session_state.last_cmd_result = {"type": "error", "message": resp.message}
                    else:
                        st.session_state.command_history.append({
                            "timestamp": ts,
                            "device": context["target_id"],
                            "command_id": context["command_id"],
                            "status": f"⚠️ {result.error_code}",
                            "message": result.error_message,
                        })
                        st.session_state.last_cmd_result = {
                            "type": "error",
                            "message": _format_transport_error(result, "transmitir o comando TCP"),
                        }

                    st.rerun()

                command_pending = is_tcp_task_pending("command_task")
                if st.button(
                    "Transmitir Payload de Controle (TCP)",
                    type="primary",
                    width="stretch",
                    disabled=command_pending,
                ):
                    if not alterar_status and not alterar_freq:
                        st.session_state.last_cmd_result = {"type": "warning", "message": "Nenhum parâmetro selecionado para sobreposição."}
                        st.rerun()
                    else:
                        req = messages_pb2.ClientRequest()
                        req.type = messages_pb2.REQUEST_TYPE_SEND_COMMAND
                        req.target_device_id = target_id
                        
                        cmd = req.command_payload
                        cmd.command_id = f"CMD-{uuid.uuid4().hex[:6].upper()}"
                        cmd.timestamp = int(time.time())
                        cmd.target_device_id = target_id
                        
                        if alterar_status:
                            cmd.update_status = True
                            cmd.target_status = status_options[novo_status_label]
                                
                        if alterar_freq:
                            cmd.update_frequency = True
                            cmd.new_frequency_secs = int(nova_freq)

                        submit_tcp_request(
                            "command_task",
                            req,
                            {
                                "target_id": target_id,
                                "command_id": cmd.command_id,
                                "update_status": bool(cmd.update_status),
                                "target_status": cmd.target_status,
                            },
                        )
                        st.session_state.last_cmd_result = {
                            "type": "info",
                            "message": "Comando enviado em segundo plano; aguardando ACK do Gateway.",
                        }

                        st.rerun()
                
                st.divider()
                st.subheader("📜 Auditoria de Atuação Recente")
                
                if st.session_state.command_history:
                    history_df = pd.DataFrame(st.session_state.command_history[-10:])
                    history_df = history_df[['timestamp', 'device', 'command_id', 'status', 'message']]
                    history_df.columns = ['Ocorrência', 'Endereço Lógico', 'Hash do Comando', 'Status Execução', 'Retorno I/O']
                    st.dataframe(history_df.iloc[::-1], width="stretch", hide_index=True)
                else:
                    st.info("📋 Tabela de auditoria vazia. Os comandos executados nesta sessão aparecerão aqui.")

# --------------------------------------------------------------------
# ABA 3: Análise Multidimensional (OLAP)
# --------------------------------------------------------------------
with tab3:
    st.subheader("📊 Agregação Analítica Servidor-Lado (SQLite WAL)")

    c_op, c_met, c_time = st.columns(3)

    with c_op:
        operacao = st.selectbox("Função de Avaliação Numérica", [
            ("📈 Média Aritmética Amostral", messages_pb2.OP_AVERAGE),
            ("📊 Desvio Padrão Amostral", messages_pb2.OP_STD_DEV),
            ("🔀 Cálculo de Maior Variação Geográfica", messages_pb2.OP_MAX_VARIATION),
        ], format_func=lambda x: x[0])

    with c_met:
        metrica_alvo = st.selectbox("Vetor de Telemetria", METRIC_OPTIONS,
                                    format_func=lambda x: x[0])

    with c_time:
        janela_horas = st.select_slider(
            "Fatia Temporal Histórica (Horas passadas)",
            options=[1, 3, 6, 12, 24, 72, 168, 720],
            value=1,
            help="Até 1h: eventos brutos | Até 24h: rollup 1m | Até 168h (7d): rollup 5m | Até 720h (30d): rollup 1h.",
        )

    completed_olap = consume_tcp_task("olap_task", "Query OLAP")
    if completed_olap:
        result, context = completed_olap
        st.session_state.olap_context = context
        if result.response is not None:
            st.session_state.olap_result = result.response
            st.session_state.olap_error = None
        else:
            st.session_state.olap_result = None
            st.session_state.olap_error = _format_transport_error(
                result,
                "executar a consulta OLAP",
                requires_gateway_db=True,
            )
        st.rerun()

    if st.button("Disparar Query ao Gateway", type="primary", width="stretch",
                 disabled=is_tcp_task_pending("olap_task")):
        req = messages_pb2.ClientRequest()
        req.type = messages_pb2.REQUEST_TYPE_ANALYTICS_QUERY
        req.query_op = operacao[1]
        req.query_metric = metrica_alvo[1]
        agora = int(time.time())
        req.end_timestamp = agora
        req.start_timestamp = agora - (janela_horas * 3600)
        submit_tcp_request("olap_task", req, {
            "operacao": operacao,
            "metrica_alvo": metrica_alvo,
            "janela_horas": janela_horas,
        })
        st.session_state.olap_result = None
        st.session_state.olap_error = None
        st.rerun()

    # Renderiza resultado armazenado (persiste entre rerenders)
    resp = st.session_state.olap_result
    ctx  = st.session_state.olap_context
    if st.session_state.olap_error:
        st.error(st.session_state.olap_error)
    elif resp and ctx:
        op_ctx      = ctx["operacao"]
        metrica_ctx = ctx["metrica_alvo"]
        janela_ctx  = ctx["janela_horas"]

        if resp.success:
            st.divider()

            col_result, col_metadata = st.columns([2, 1])

            with col_result:
                icon  = METRIC_ICONS.get(metrica_ctx[1], "📊")
                unit  = METRIC_UNITS.get(metrica_ctx[1], "")
                value = resp.analytics_result

                label_desc = {
                    messages_pb2.OP_AVERAGE: "Média",
                    messages_pb2.OP_STD_DEV: "Desvio padrão amostral",
                    messages_pb2.OP_MAX_VARIATION: "Maior variação por dispositivo",
                }.get(op_ctx[1], "Resultado")
                st.metric(label=f"{icon} {label_desc} — {metrica_ctx[0]}",
                          value=f"{value:.2f} {unit}".strip())

                assessment = assess_analytics_value(
                    metrica_ctx[1], value, is_average=op_ctx[1] == messages_pb2.OP_AVERAGE
                )
                if assessment:
                    kind, message = assessment
                    {"success": st.success, "warning": st.warning,
                     "error": st.error, "info": st.info}[kind](message)
                elif op_ctx[1] != messages_pb2.OP_AVERAGE:
                    st.caption("Desvio padrão e amplitude descrevem dispersão; as faixas de nível se aplicam à média.")

                # Desenho da Linha Temporal Nativa (Isolado de sessões fantasma)
                st.subheader(f"📈 Extração do Histórico Contínuo ({janela_ctx}h)")

                if len(resp.graph_points) > 0:
                    chart_pivot = build_history_chart(resp.graph_points)
                    st.line_chart(chart_pivot, width="stretch", height=360)
                    st.caption("Horários em UTC; amostras do mesmo sensor e instante são agrupadas pela média.")
                else:
                    st.info("📋 Base de dados desprovida de medições brutas no intervalo de amostragem requisitado.")

            with col_metadata:
                st.info(f"📋 **Estatística da Extração SQL:**\n\n{resp.result_metadata}\n\n**Escopo Analítico:**\n{janela_ctx} hora(s)")
                st.caption(f"**Token de Assinatura (ID):** {resp.message_id}")
                st.caption(f"**Geração do Report:** {format_utc_timestamp(resp.timestamp)}")
        else:
            st.warning(f"⚠️ Restrição Computacional do Gateway: {resp.message}")
    elif resp is not None:
        st.error(_format_transport_error(
            TcpRequestResult(error_code="REQUEST_FAILED"),
            "executar a consulta OLAP",
            requires_gateway_db=True,
        ))

    # Informações sobre o processamento
    st.divider()
    with st.expander("Como funciona o OLAP no Gateway?"):
        st.markdown("""
        O Gateway implementa **Online Analytical Processing (OLAP)** para análises rápidas:

        - **Média Aritmética**: média simples dos valores da série temporal
        - **Desvio Padrão Amostral**: dispersão dos dados em relação à média, com divisor n − 1
        - **Maior Variação por Dispositivo**: identifica o sensor com maior amplitude (máx − mín) na janela selecionada

        O servidor transmite o resultado agregado e uma série de pontos para desenhar o histórico.

        **Métricas disponíveis por sensor:**
        | Sensor | Métricas |
        |--------|----------|
        | 🌡️ Estação Ambiental (C) | 13: clima, ar, vento, pressão, chuva, ruído, visibilidade e UV |
        | 💡 Poste Inteligente (Lua) | 8: luminosidade, potência, energia, tensão, corrente e estado do LED |
        | 🚦 Semáforo (Java) | 8: fase, fila, espera, velocidade, ocupação, ciclo, pedestres e tempo de verde |
        | 📹 Câmera de Tráfego (Python) | 8: fluxo, infrações, velocidade, ocupação, acidentes, pedestres, confiança e veículos pesados |
        | 🅿️ Estacionamento (Go) | 11: vagas, ocupação, rotatividade, chegadas/saídas, espera, receita e recarga elétrica |
        | 🚰 Água (Rust) | 8: nível, vazão, pressão, pH, turbidez, temperatura, condutividade e vazamento |
        | 🗑️ Lixeira (TypeScript) | 9: ocupação, peso, temperatura, umidade, bateria, sinal, coletas, inclinação e aquecimento |

        **Referência de qualidade do ar (AQI — EPA):**
        `0–50` Bom · `51–100` Moderado · `101–150` Insalubre (sensíveis) ·
        `151–200` Insalubre · `201–300` Muito insalubre · `>300` Perigoso
        """)

# --------------------------------------------------------------------
# ABA 4: Inspeção Individual (Diagnóstico Local Vetorizado)
# --------------------------------------------------------------------
with tab4:
    st.subheader("🔍 Inspeção Individual e Diagnóstico de Telemetria")

    if not st.session_state.device_history:
        st.info("Topologia desconhecida. Sincronize a rede na aba 'Fontes de Dados'.")
    else:
        all_devices  = st.session_state.device_history
        # Indexação por device_id usando dicts.
        device_lookup = {d["device_id"]: d for d in all_devices}

        c_dev, c_metric, c_time = st.columns([2, 2, 1])

        with c_dev:
            if st.session_state.get("tab4_selected_device_id") not in device_lookup:
                st.session_state.tab4_selected_device_id = next(iter(device_lookup))
            target_inspec_id = st.selectbox(
                "Nó Analisado",
                options=list(device_lookup.keys()),
                key="tab4_selected_device_id",
            )

        selected_inspec_device = device_lookup[target_inspec_id]
        available_metrics = DEVICE_METRICS_MAP.get(selected_inspec_device["type"], ["state"])

        with c_metric:
            metrica_inspec_alvo = st.selectbox(
                "Métrica Operacional",
                options=available_metrics,
                format_func=lambda x: f"{METRIC_ICONS.get(x, '📊')} {x.replace('_', ' ').title()}",
            )

        with c_time:
            janela_inspec = st.slider(
                "Janela (Horas)",
                min_value=1,
                max_value=24,
                value=1,
                key="tab4_slider",
            )

        # Consome resultado de inspeção enviado em background.
        completed_inspec = consume_tcp_task("inspection_task", "Varredura do sensor")
        if completed_inspec:
            result, context = completed_inspec
            st.session_state.inspection_context = context
            if result.response is not None:
                st.session_state.inspection_result = result.response
                st.session_state.inspection_error = None
            else:
                st.session_state.inspection_result = None
                st.session_state.inspection_error = _format_transport_error(
                    result,
                    "executar a inspeção individual",
                    requires_gateway_db=True,
                )
            st.rerun()

        if st.button("Executar Varredura do Sensor", type="primary", width="stretch",
                     disabled=is_tcp_task_pending("inspection_task")):
            req = messages_pb2.ClientRequest()
            req.type            = messages_pb2.REQUEST_TYPE_ANALYTICS_QUERY
            req.query_op        = messages_pb2.OP_AVERAGE
            req.query_metric    = metrica_inspec_alvo
            req.target_device_id = target_inspec_id
            agora = int(time.time())
            req.end_timestamp   = agora
            req.start_timestamp = agora - (janela_inspec * 3600)
            submit_tcp_request("inspection_task", req, {
                "target_id":    target_inspec_id,
                "metrica":      metrica_inspec_alvo,
                "janela":       janela_inspec,
            })
            st.session_state.inspection_result  = None
            st.session_state.inspection_context = None
            st.session_state.inspection_error = None
            st.rerun()

        # Renderiza resultado armazenado (persiste entre rerenders)
        resp = st.session_state.inspection_result
        ctx  = st.session_state.inspection_context
        if st.session_state.inspection_error:
            st.error(st.session_state.inspection_error)
        elif resp and ctx:
            if resp.success:
                filtered_points = [
                    pt for pt in resp.graph_points
                    if pt.device_id == ctx["target_id"]
                ]

                if not filtered_points:
                    st.warning(
                        f"Não há pontos de `{ctx['metrica']}` emitidos por "
                        f"`{ctx['target_id']}` na janela solicitada."
                    )
                else:
                    df_inspec = build_history_frame(filtered_points)

                    df_inspec["delta_t"] = df_inspec["timestamp"].diff()
                    mean_interval = df_inspec["delta_t"].mean()
                    same_second_samples = int((df_inspec["delta_t"] == 0.0).sum())
                    same_second_rate = (
                        (same_second_samples / len(df_inspec)) * 100
                        if len(df_inspec) > 0 else 0.0
                    )

                    st.divider()
                    st.markdown(f"### Saúde Operacional: `{ctx['target_id']}`")

                    col_kpi1, col_kpi2, col_kpi3 = st.columns(3)
                    col_kpi1.metric("Amostras Extraídas", len(df_inspec))

                    interval_label = (
                        "Amostra insuficiente"
                        if pd.isna(mean_interval)
                        else f"{mean_interval:.2f}s"
                    )
                    col_kpi2.metric(
                        "Intervalo Médio Entre Amostras",
                        interval_label,
                        help="Média do intervalo entre timestamps consecutivos enviados pelo sensor.",
                    )
                    col_kpi3.metric(
                        "Eventos no Mesmo Segundo",
                        f"{same_second_rate:.1f}%",
                        f"{same_second_samples} ocorrência(s)",
                        delta_color="off",
                        help=(
                            "Taxa de eventos com timestamps idênticos. Comportamento esperado em rajadas "
                            "ou quando limiares são detectados (telemetria periódica + evento disparado no mesmo segundo). "
                            "O gateway deduplicou por (timestamp, message_id), então todos os eventos são legítimos."
                        ),
                    )

                    st.markdown("---")
                    col_graph, col_table = st.columns([2, 1])

                    with col_graph:
                        st.write(f"#### Comportamento do Sinal: **{ctx['metrica']}**")
                        st.line_chart(
                            build_history_chart(filtered_points),
                            width="stretch",
                            height=350,
                        )
                        st.caption("Horários em UTC; amostras do mesmo instante são agrupadas pela média.")

                    with col_table:
                        unit = METRIC_UNITS.get(ctx["metrica"], "")
                        value_label = (
                            f"Medição ({unit})" if unit else "Medição"
                        )
                        st.write("#### Registros do Sensor")
                        st.dataframe(
                            df_inspec[["Horário UTC", "value"]].rename(
                                columns={"value": value_label}
                            ),
                            width="stretch",
                            hide_index=True,
                        )
            elif resp:
                st.error(f"Falha na extração de dados do nó: {resp.message}")
        elif resp is not None:
            st.error(_format_transport_error(
                TcpRequestResult(error_code="REQUEST_FAILED"),
                "executar a inspeção individual",
                requires_gateway_db=True,
            ))
