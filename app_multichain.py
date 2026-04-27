#!/usr/bin/env python3
"""
Recuperador MultiChain v5 — Interfaz Gráfica de Escritorio
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Requiere:
    pip install customtkinter eth-account mnemonic bip-utils aiohttp requests

Uso:
    python app_multichain.py
"""

import asyncio
import csv
import io
import itertools
import json
import math
import os
import queue
import sys
import threading
import time
from datetime import datetime
from multiprocessing import Pool, cpu_count
from pathlib import Path

import customtkinter as ctk
from eth_account import Account
from mnemonic import Mnemonic
from bip_utils import Bip39SeedGenerator, Bip44, Bip44Coins
from PyInstaller.utils.hooks import collect_all

datas, binaries, hiddenimports_extra = collect_all('coincurve')
hiddenimports += hiddenimports_extra

import aiohttp
import requests

# ─── Configuración ────────────────────────────────────────────────────────────
SCRIPT_DIR          = Path(__file__).resolve().parent
RESULTADOS_FILE     = SCRIPT_DIR / "resultados_v5.csv"
SALDO_POSITIVO_FILE = SCRIPT_DIR / "saldo_positivo_v5.csv"
CHECKPOINT_FILE     = SCRIPT_DIR / "checkpoint_v5.json"

CHAINS = {
    "ethereum": {"name": "Ethereum",       "type": "evm",    "rpc_url": os.getenv("ETHEREUM_RPC","https://rpc.ankr.com/eth"),             "decimals": 18},
    "bsc":      {"name": "BNB Chain",      "type": "evm",    "rpc_url": os.getenv("BSC_RPC",     "https://bsc-dataseed.binance.org/"),     "decimals": 18},
    "polygon":  {"name": "Polygon",        "type": "evm",    "rpc_url": os.getenv("POLYGON_RPC", "https://polygon-rpc.com/"),             "decimals": 18},
    "arbitrum": {"name": "Arbitrum",       "type": "evm",    "rpc_url": os.getenv("ARBITRUM_RPC","https://arb1.arbitrum.io/rpc"),         "decimals": 18},
    "solana":   {"name": "Solana",         "type": "solana", "rpc_url": os.getenv("SOLANA_RPC",  "https://api.mainnet-beta.solana.com"),   "decimals": 9},
}

# BIP39 wordlist en inglés (cargada desde la librería mnemonic)
_mnemo = Mnemonic("english")
BIP39_WORDS: list[str] = _mnemo.wordlist

Account.enable_unaudited_hdwallet_features()

# ─── Lógica de proceso (misma que v5, adaptada para cola de mensajes) ─────────

def _init_worker():
    global _validator
    Account.enable_unaudited_hdwallet_features()
    _validator = Mnemonic("english")

def _derivar_frase(frase_tuple: tuple):
    frase = " ".join(frase_tuple)
    if not _validator.check(frase):
        return None
    try:
        evm_address = Account.from_mnemonic(frase).address
    except Exception:
        return None
    solana_address = None
    try:
        seed_bytes = Bip39SeedGenerator(frase).Generate()
        solana_address = Bip44.FromSeed(seed_bytes, Bip44Coins.SOLANA).DeriveDefaultPath().PublicKey().ToAddress()
    except Exception:
        pass
    return (frase, evm_address, solana_address)

async def _get_evm_balance(session, url, address, decimals):
    payload = {"jsonrpc":"2.0","method":"eth_getBalance","params":[address,"latest"],"id":1}
    try:
        async with session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=15)) as r:
            data = await r.json(content_type=None)
            if "result" in data:
                return int(data["result"], 16) / (10**decimals)
    except Exception:
        pass
    return None

async def _get_solana_balance(session, url, address, decimals):
    payload = {"jsonrpc":"2.0","id":1,"method":"getBalance","params":[address,{"commitment":"finalized"}]}
    try:
        async with session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=15)) as r:
            data = await r.json(content_type=None)
            if "result" in data and "value" in data["result"]:
                return int(data["result"]["value"]) / (10**decimals)
    except Exception:
        pass
    return None

async def _consultar_frase(session, frase, evm_address, solana_address):
    tareas = {}
    for key, chain in CHAINS.items():
        if chain["type"] == "evm":
            tareas[key] = _get_evm_balance(session, chain["rpc_url"], evm_address, chain["decimals"])
        elif chain["type"] == "solana" and solana_address:
            tareas[key] = _get_solana_balance(session, chain["rpc_url"], solana_address, chain["decimals"])
    valores = await asyncio.gather(*tareas.values(), return_exceptions=True)
    return dict(zip(tareas.keys(), valores))

async def _procesar_lote_async(lote, stats, msg_queue, max_conn=50):
    connector = aiohttp.TCPConnector(limit=max_conn, limit_per_host=10)
    async with aiohttp.ClientSession(connector=connector) as session:
        resultados = await asyncio.gather(
            *[_consultar_frase(session, f, e, s) for f, e, s in lote],
            return_exceptions=True
        )
    for (frase, evm_addr, sol_addr), resultado in zip(lote, resultados):
        if isinstance(resultado, Exception):
            continue
        for chain_key, saldo in resultado.items():
            chain = CHAINS[chain_key]
            address = evm_addr if chain["type"] == "evm" else sol_addr
            if address is None:
                continue
            if saldo is not None and not isinstance(saldo, Exception):
                _guardar_resultado(chain_key, frase, address, saldo, True)
                if saldo > 0:
                    stats["saldo_positivo"] += 1
                    msg_queue.put(("saldo", chain_key, address, saldo, frase))
            else:
                _guardar_resultado(chain_key, frase, address, 0, False)

def _guardar_resultado(chain, semilla, direccion, saldo, existe):
    with open(RESULTADOS_FILE, "a", newline="", encoding="utf-8") as f:
        csv.writer(f).writerow([chain, semilla, direccion, saldo, datetime.now().isoformat(), "SÍ" if existe else "NO"])

def _guardar_saldo_positivo(chain, semilla, direccion, saldo):
    with open(SALDO_POSITIVO_FILE, "a", newline="", encoding="utf-8") as f:
        csv.writer(f).writerow([chain, semilla, direccion, saldo, datetime.now().isoformat()])

def _guardar_checkpoint(indice, frase):
    with open(CHECKPOINT_FILE, "w", encoding="utf-8") as f:
        json.dump({"indice": indice, "frase": frase, "fecha": datetime.now().isoformat()}, f)

def _cargar_checkpoint():
    try:
        with open(CHECKPOINT_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data.get("indice", 0), data.get("frase", None)
    except Exception:
        return 0, None

def proceso_recuperador(palabras: list, workers: int, lote_size: int, msg_queue: queue.Queue, stop_event: threading.Event, reanudar: bool):
    """Función ejecutada en hilo separado. Comunica el progreso vía msg_queue."""
    frase_base = " ".join(palabras)
    total = math.factorial(12)

    indice_inicial = 0
    if reanudar:
        indice_inicial, frase_chk = _cargar_checkpoint()
        if frase_chk != frase_base:
            indice_inicial = 0

    msg_queue.put(("log", f"🚀 Iniciando — {total:,} permutaciones totales"))
    msg_queue.put(("log", f"   Workers: {workers} | Lote: {lote_size:,} | Inicio: {indice_inicial:,}"))
    msg_queue.put(("total", total, indice_inicial))

    stats = {"frases_validas": 0, "saldo_positivo": 0}
    inicio = time.time()

    permutaciones = itertools.islice(itertools.permutations(palabras), indice_inicial, None)
    lote_actual = []
    i = indice_inicial

    try:
        with Pool(processes=workers, initializer=_init_worker) as pool:
            for perm in permutaciones:
                if stop_event.is_set():
                    msg_queue.put(("log", "⏹️  Proceso detenido por el usuario."))
                    break

                lote_actual.append(perm)
                i += 1

                if len(lote_actual) >= lote_size:
                    resultados_cpu = pool.map(_derivar_frase, lote_actual)
                    validas = [r for r in resultados_cpu if r is not None]
                    stats["frases_validas"] += len(validas)
                    if validas:
                        asyncio.run(_procesar_lote_async(validas, stats, msg_queue))
                    elapsed = time.time() - inicio
                    vel = (i - indice_inicial) / elapsed if elapsed > 0 else 0
                    msg_queue.put(("progreso", i - indice_inicial, stats["frases_validas"], stats["saldo_positivo"], vel))
                    _guardar_checkpoint(i, frase_base)
                    lote_actual = []

            # Último lote
            if lote_actual and not stop_event.is_set():
                resultados_cpu = pool.map(_derivar_frase, lote_actual)
                validas = [r for r in resultados_cpu if r is not None]
                stats["frases_validas"] += len(validas)
                if validas:
                    asyncio.run(_procesar_lote_async(validas, stats, msg_queue))

    except Exception as e:
        msg_queue.put(("log", f"❌ Error inesperado: {e}"))
    finally:
        _guardar_checkpoint(i, frase_base)
        elapsed = time.time() - inicio
        msg_queue.put(("fin", i - indice_inicial, stats["frases_validas"], stats["saldo_positivo"], elapsed))

# ─── Interfaz Gráfica ─────────────────────────────────────────────────────────

ctk.set_appearance_mode("dark")
ctk.set_default_color_theme("blue")

DARK_BG    = "#0d1117"
PANEL_BG   = "#161b22"
CARD_BG    = "#21262d"
ACCENT     = "#58a6ff"
ACCENT2    = "#3fb950"
WARN       = "#f0883e"
DANGER     = "#f85149"
TEXT_PRI   = "#e6edf3"
TEXT_SEC   = "#8b949e"
BORDER     = "#30363d"


class WordSelector(ctk.CTkToplevel):
    """Ventana emergente para seleccionar las 12 palabras del BIP39."""

    def __init__(self, parent, slot_index: int, callback):
        super().__init__(parent)
        self.title(f"Palabra #{slot_index + 1}")
        self.geometry("420x540")
        self.resizable(False, False)
        self.configure(fg_color=DARK_BG)
        self.callback = callback
        self.slot_index = slot_index
        self._filtered = BIP39_WORDS.copy()

        # Búsqueda
        search_frame = ctk.CTkFrame(self, fg_color=PANEL_BG, corner_radius=10)
        search_frame.pack(fill="x", padx=16, pady=(16, 8))
        ctk.CTkLabel(search_frame, text="🔍 Buscar palabra BIP39",
                     font=ctk.CTkFont("Courier New", 13, "bold"),
                     text_color=ACCENT).pack(anchor="w", padx=12, pady=(10,4))
        self.search_var = ctk.StringVar()
        self.search_var.trace_add("write", self._on_search)
        ctk.CTkEntry(search_frame, textvariable=self.search_var,
                     placeholder_text="Escribe para filtrar...",
                     fg_color=CARD_BG, border_color=BORDER,
                     text_color=TEXT_PRI, font=ctk.CTkFont("Courier New", 13)
                     ).pack(fill="x", padx=12, pady=(0,10))

        # Lista
        list_frame = ctk.CTkFrame(self, fg_color=PANEL_BG, corner_radius=10)
        list_frame.pack(fill="both", expand=True, padx=16, pady=(0,16))
        self.listbox = ctk.CTkScrollableFrame(list_frame, fg_color=CARD_BG, corner_radius=8)
        self.listbox.pack(fill="both", expand=True, padx=8, pady=8)
        self._render_list(BIP39_WORDS)
        self.grab_set()

    def _render_list(self, words):
        for widget in self.listbox.winfo_children():
            widget.destroy()
        for word in words[:300]:   # limitar para fluidez
            btn = ctk.CTkButton(
                self.listbox, text=word,
                fg_color="transparent", hover_color=CARD_BG,
                text_color=TEXT_PRI, font=ctk.CTkFont("Courier New", 13),
                anchor="w", height=28,
                command=lambda w=word: self._select(w)
            )
            btn.pack(fill="x", pady=1)

    def _on_search(self, *_):
        q = self.search_var.get().lower()
        filtered = [w for w in BIP39_WORDS if q in w] if q else BIP39_WORDS
        self._render_list(filtered)

    def _select(self, word):
        self.callback(self.slot_index, word)
        self.destroy()


class MultiChainApp(ctk.CTk):

    def __init__(self):
        super().__init__()
        self.title("MultiChain Recovery v5")
        self.geometry("1100x780")
        self.minsize(900, 660)
        self.configure(fg_color=DARK_BG)

        self._msg_queue: queue.Queue = queue.Queue()
        self._stop_event = threading.Event()
        self._worker_thread: threading.Thread | None = None

        self._word_vars: list[ctk.StringVar] = [ctk.StringVar() for _ in range(12)]
        self._total_perm = math.factorial(12)
        self._inicio_ts = None

        self._build_ui()
        self._poll_queue()

    # ── Construcción de UI ────────────────────────────────────────────────────

    def _build_ui(self):
        # Header
        header = ctk.CTkFrame(self, fg_color=PANEL_BG, corner_radius=0, height=58)
        header.pack(fill="x")
        header.pack_propagate(False)
        ctk.CTkLabel(header, text="⛓  MultiChain Recovery",
                     font=ctk.CTkFont("Courier New", 20, "bold"),
                     text_color=ACCENT).pack(side="left", padx=24, pady=14)
        ctk.CTkLabel(header, text="v5 · asyncio + multiprocessing",
                     font=ctk.CTkFont("Courier New", 12),
                     text_color=TEXT_SEC).pack(side="left", pady=14)

        # Contenedor principal
        main = ctk.CTkFrame(self, fg_color="transparent")
        main.pack(fill="both", expand=True, padx=16, pady=12)
        main.columnconfigure(0, weight=3)
        main.columnconfigure(1, weight=2)
        main.rowconfigure(0, weight=1)

        left  = ctk.CTkFrame(main, fg_color="transparent")
        left.grid(row=0, column=0, sticky="nsew", padx=(0,8))
        right = ctk.CTkFrame(main, fg_color="transparent")
        right.grid(row=0, column=1, sticky="nsew")

        self._build_left(left)
        self._build_right(right)

    def _build_left(self, parent):
        # ── Panel de entrada ──────────────────────────────────────────────
        input_card = ctk.CTkFrame(parent, fg_color=PANEL_BG, corner_radius=12)
        input_card.pack(fill="x", pady=(0,10))

        ctk.CTkLabel(input_card, text="🔑  Frase Semilla (12 palabras)",
                     font=ctk.CTkFont("Courier New", 14, "bold"),
                     text_color=ACCENT).pack(anchor="w", padx=16, pady=(14,4))
        ctk.CTkLabel(input_card,
                     text="Pega la frase completa abajo, o selecciona cada palabra con los botones.",
                     font=ctk.CTkFont("Courier New", 11), text_color=TEXT_SEC
                     ).pack(anchor="w", padx=16, pady=(0,8))

        # Texto directo
        paste_frame = ctk.CTkFrame(input_card, fg_color=CARD_BG, corner_radius=8)
        paste_frame.pack(fill="x", padx=16, pady=(0,6))
        self.phrase_entry = ctk.CTkTextbox(paste_frame, height=52, fg_color="transparent",
                                           text_color=TEXT_PRI, font=ctk.CTkFont("Courier New", 13),
                                           border_width=0, wrap="word")
        self.phrase_entry.pack(fill="x", padx=8, pady=6)
        ctk.CTkButton(input_card, text="📋  Cargar desde texto",
                      fg_color=ACCENT, hover_color="#1f6feb",
                      font=ctk.CTkFont("Courier New", 12, "bold"),
                      text_color=DARK_BG, height=32, corner_radius=8,
                      command=self._load_from_text).pack(padx=16, pady=(0,14))

        # Divider
        div = ctk.CTkFrame(input_card, fg_color=BORDER, height=1)
        div.pack(fill="x", padx=16, pady=2)
        ctk.CTkLabel(input_card, text="— O selecciona palabra por palabra —",
                     font=ctk.CTkFont("Courier New", 11), text_color=TEXT_SEC
                     ).pack(pady=6)

        # Grid de 12 palabras
        grid = ctk.CTkFrame(input_card, fg_color="transparent")
        grid.pack(padx=16, pady=(0,14), fill="x")
        for idx in range(12):
            row, col = divmod(idx, 3)
            cell = ctk.CTkFrame(grid, fg_color=CARD_BG, corner_radius=8)
            cell.grid(row=row, column=col, padx=4, pady=4, sticky="ew")
            grid.columnconfigure(col, weight=1)
            ctk.CTkLabel(cell, text=f"{idx+1:02d}",
                         font=ctk.CTkFont("Courier New", 10, "bold"),
                         text_color=TEXT_SEC, width=24).pack(side="left", padx=(8,0))
            entry = ctk.CTkEntry(cell, textvariable=self._word_vars[idx],
                                 fg_color="transparent", border_width=0,
                                 text_color=ACCENT2, font=ctk.CTkFont("Courier New", 12, "bold"),
                                 width=90)
            entry.pack(side="left", padx=4, pady=4)
            ctk.CTkButton(cell, text="⌄", width=26, height=26, corner_radius=6,
                          fg_color=BORDER, hover_color=ACCENT, text_color=TEXT_PRI,
                          command=lambda i=idx: self._open_selector(i)
                          ).pack(side="right", padx=6)

        # Botón limpiar
        ctk.CTkButton(input_card, text="🗑  Limpiar todo",
                      fg_color="transparent", border_width=1, border_color=BORDER,
                      text_color=TEXT_SEC, font=ctk.CTkFont("Courier New", 11),
                      height=28, corner_radius=8, hover_color=CARD_BG,
                      command=self._clear_words).pack(pady=(0,14))

        # ── Panel de opciones ─────────────────────────────────────────────
        opt_card = ctk.CTkFrame(parent, fg_color=PANEL_BG, corner_radius=12)
        opt_card.pack(fill="x", pady=(0,10))
        ctk.CTkLabel(opt_card, text="⚙️  Opciones",
                     font=ctk.CTkFont("Courier New", 13, "bold"),
                     text_color=ACCENT).pack(anchor="w", padx=16, pady=(12,8))

        opts_row = ctk.CTkFrame(opt_card, fg_color="transparent")
        opts_row.pack(fill="x", padx=16, pady=(0,12))
        opts_row.columnconfigure((0,1,2), weight=1)

        def labeled_spin(parent, label, col, default, mn, mx):
            f = ctk.CTkFrame(parent, fg_color=CARD_BG, corner_radius=8)
            f.grid(row=0, column=col, padx=4, sticky="ew")
            ctk.CTkLabel(f, text=label, font=ctk.CTkFont("Courier New", 10),
                         text_color=TEXT_SEC).pack(padx=10, pady=(8,2))
            var = ctk.StringVar(value=str(default))
            ctk.CTkEntry(f, textvariable=var, width=80, justify="center",
                         fg_color="transparent", text_color=TEXT_PRI,
                         font=ctk.CTkFont("Courier New", 13, "bold"),
                         border_width=0).pack(pady=(0,8))
            return var

        self._workers_var    = labeled_spin(opts_row, f"Workers CPU\n(máx {cpu_count()})", 0, cpu_count(), 1, cpu_count())
        self._lote_var       = labeled_spin(opts_row, "Tamaño\nde lote",  1, 500,        100, 5000)
        self._conexiones_var = labeled_spin(opts_row, "Conexiones\nHTTP", 2, 50,          10,  200)

        self.chk_reanudar = ctk.CTkCheckBox(opt_card, text="Reanudar desde checkpoint",
                                             font=ctk.CTkFont("Courier New", 12),
                                             text_color=TEXT_PRI, fg_color=ACCENT,
                                             hover_color="#1f6feb")
        self.chk_reanudar.pack(anchor="w", padx=20, pady=(0,12))

        # ── Botones de control ────────────────────────────────────────────
        ctrl = ctk.CTkFrame(parent, fg_color="transparent")
        ctrl.pack(fill="x")
        self.btn_start = ctk.CTkButton(ctrl, text="▶  INICIAR BÚSQUEDA",
                                        fg_color=ACCENT2, hover_color="#2ea043",
                                        font=ctk.CTkFont("Courier New", 14, "bold"),
                                        text_color=DARK_BG, height=44, corner_radius=10,
                                        command=self._start)
        self.btn_start.pack(side="left", expand=True, fill="x", padx=(0,6))
        self.btn_stop = ctk.CTkButton(ctrl, text="⏹  DETENER",
                                       fg_color=DANGER, hover_color="#da3633",
                                       font=ctk.CTkFont("Courier New", 14, "bold"),
                                       text_color="white", height=44, corner_radius=10,
                                       state="disabled", command=self._stop)
        self.btn_stop.pack(side="left", expand=True, fill="x", padx=(6,0))

    def _build_right(self, parent):
        # ── Panel de progreso ─────────────────────────────────────────────
        prog_card = ctk.CTkFrame(parent, fg_color=PANEL_BG, corner_radius=12)
        prog_card.pack(fill="x", pady=(0,10))
        ctk.CTkLabel(prog_card, text="📊  Progreso",
                     font=ctk.CTkFont("Courier New", 13, "bold"),
                     text_color=ACCENT).pack(anchor="w", padx=16, pady=(12,8))

        self.progress_bar = ctk.CTkProgressBar(prog_card, height=14, corner_radius=7,
                                                fg_color=CARD_BG, progress_color=ACCENT)
        self.progress_bar.set(0)
        self.progress_bar.pack(fill="x", padx=16, pady=(0,8))

        stats_grid = ctk.CTkFrame(prog_card, fg_color="transparent")
        stats_grid.pack(fill="x", padx=16, pady=(0,12))
        stats_grid.columnconfigure((0,1), weight=1)

        def stat_box(parent, label, row, col, color=TEXT_PRI):
            f = ctk.CTkFrame(parent, fg_color=CARD_BG, corner_radius=8)
            f.grid(row=row, column=col, padx=3, pady=3, sticky="ew")
            ctk.CTkLabel(f, text=label, font=ctk.CTkFont("Courier New", 10),
                         text_color=TEXT_SEC).pack(pady=(6,0))
            var = ctk.StringVar(value="—")
            ctk.CTkLabel(f, textvariable=var, font=ctk.CTkFont("Courier New", 16, "bold"),
                         text_color=color).pack(pady=(0,6))
            return var

        self._stat_procesadas  = stat_box(stats_grid, "Procesadas",    0, 0)
        self._stat_validas     = stat_box(stats_grid, "Válidas BIP39", 0, 1)
        self._stat_velocidad   = stat_box(stats_grid, "Velocidad",     1, 0, ACCENT)
        self._stat_saldo_pos   = stat_box(stats_grid, "Saldo +",       1, 1, ACCENT2)

        self._stat_pct = ctk.StringVar(value="0.000%")
        ctk.CTkLabel(prog_card, textvariable=self._stat_pct,
                     font=ctk.CTkFont("Courier New", 11), text_color=TEXT_SEC
                     ).pack(pady=(0,10))

        # ── Panel de saldos positivos ─────────────────────────────────────
        pos_card = ctk.CTkFrame(parent, fg_color=PANEL_BG, corner_radius=12)
        pos_card.pack(fill="x", pady=(0,10))
        ctk.CTkLabel(pos_card, text="💰  Saldos Positivos Encontrados",
                     font=ctk.CTkFont("Courier New", 13, "bold"),
                     text_color=ACCENT2).pack(anchor="w", padx=16, pady=(12,8))
        self.saldos_box = ctk.CTkScrollableFrame(pos_card, fg_color=CARD_BG,
                                                  corner_radius=8, height=140)
        self.saldos_box.pack(fill="x", padx=12, pady=(0,12))
        self._no_saldo_label = ctk.CTkLabel(self.saldos_box,
                                             text="Sin resultados aún...",
                                             font=ctk.CTkFont("Courier New", 11),
                                             text_color=TEXT_SEC)
        self._no_saldo_label.pack(pady=16)

        # ── Log ───────────────────────────────────────────────────────────
        log_card = ctk.CTkFrame(parent, fg_color=PANEL_BG, corner_radius=12)
        log_card.pack(fill="both", expand=True)
        header_log = ctk.CTkFrame(log_card, fg_color="transparent")
        header_log.pack(fill="x", padx=16, pady=(12,6))
        ctk.CTkLabel(header_log, text="📟  Log en tiempo real",
                     font=ctk.CTkFont("Courier New", 13, "bold"),
                     text_color=ACCENT).pack(side="left")
        ctk.CTkButton(header_log, text="Limpiar", width=70, height=24,
                      fg_color="transparent", border_width=1, border_color=BORDER,
                      text_color=TEXT_SEC, font=ctk.CTkFont("Courier New", 10),
                      corner_radius=6, hover_color=CARD_BG,
                      command=self._clear_log).pack(side="right")
        self.log_box = ctk.CTkTextbox(log_card, fg_color=CARD_BG, corner_radius=8,
                                       text_color=TEXT_PRI, font=ctk.CTkFont("Courier New", 11),
                                       state="disabled", wrap="word")
        self.log_box.pack(fill="both", expand=True, padx=12, pady=(0,12))

    # ── Acciones de UI ────────────────────────────────────────────────────────

    def _log(self, msg: str):
        ts = datetime.now().strftime("%H:%M:%S")
        self.log_box.configure(state="normal")
        self.log_box.insert("end", f"[{ts}] {msg}\n")
        self.log_box.see("end")
        self.log_box.configure(state="disabled")

    def _clear_log(self):
        self.log_box.configure(state="normal")
        self.log_box.delete("1.0", "end")
        self.log_box.configure(state="disabled")

    def _clear_words(self):
        for v in self._word_vars:
            v.set("")
        self.phrase_entry.delete("1.0", "end")

    def _load_from_text(self):
        text = self.phrase_entry.get("1.0", "end").strip()
        words = text.split()
        if len(words) != 12:
            self._log(f"❌ La frase debe tener 12 palabras, tiene {len(words)}.")
            return
        for i, w in enumerate(words):
            self._word_vars[i].set(w.lower())
        self._log("✅ Frase cargada en los campos.")

    def _open_selector(self, slot_index: int):
        WordSelector(self, slot_index, self._on_word_selected)

    def _on_word_selected(self, slot_index: int, word: str):
        self._word_vars[slot_index].set(word)

    def _get_words(self) -> list[str] | None:
        words = [v.get().strip().lower() for v in self._word_vars]
        if any(w == "" for w in words):
            return None
        return words

    def _start(self):
        words = self._get_words()
        if words is None:
            self._log("❌ Completa las 12 palabras antes de iniciar.")
            return

        # Validar palabras BIP39
        invalid = [w for w in words if w not in BIP39_WORDS]
        if invalid:
            self._log(f"❌ Palabras no válidas en BIP39: {', '.join(invalid)}")
            return

        try:
            workers    = int(self._workers_var.get())
            lote_size  = int(self._lote_var.get())
            conexiones = int(self._conexiones_var.get())
        except ValueError:
            self._log("❌ Los valores de opciones deben ser números enteros.")
            return

        reanudar = self.chk_reanudar.get()
        self._stop_event.clear()
        self.btn_start.configure(state="disabled")
        self.btn_stop.configure(state="normal")
        self._inicio_ts = time.time()
        self._log(f"▶ Iniciando con palabras: {' '.join(words)}")

        self._worker_thread = threading.Thread(
            target=proceso_recuperador,
            args=(words, workers, lote_size, self._msg_queue, self._stop_event, reanudar),
            daemon=True
        )
        self._worker_thread.start()

    def _stop(self):
        self._stop_event.set()
        self.btn_stop.configure(state="disabled")
        self._log("⏸ Enviando señal de parada...")

    def _poll_queue(self):
        """Lee mensajes del hilo worker cada 100ms."""
        try:
            while True:
                msg = self._msg_queue.get_nowait()
                kind = msg[0]

                if kind == "log":
                    self._log(msg[1])

                elif kind == "total":
                    _, total, inicio = msg
                    self._log(f"📐 Total permutaciones: {total:,} | Inicio desde: {inicio:,}")

                elif kind == "progreso":
                    _, procesadas, validas, saldo_pos, vel = msg
                    pct = procesadas / self._total_perm
                    self.progress_bar.set(pct)
                    self._stat_procesadas.set(f"{procesadas:,}")
                    self._stat_validas.set(f"{validas:,}")
                    self._stat_velocidad.set(f"{vel:.0f}/s")
                    self._stat_saldo_pos.set(str(saldo_pos))
                    self._stat_pct.set(f"{pct*100:.4f}% completado")

                elif kind == "saldo":
                    _, chain, address, saldo, frase = msg
                    self._no_saldo_label.pack_forget()
                    card = ctk.CTkFrame(self.saldos_box, fg_color=PANEL_BG, corner_radius=8)
                    card.pack(fill="x", pady=3)
                    ctk.CTkLabel(card, text=f"💰 {chain.upper()}  {saldo:.8f}",
                                 font=ctk.CTkFont("Courier New", 12, "bold"),
                                 text_color=ACCENT2).pack(anchor="w", padx=10, pady=(6,2))
                    ctk.CTkLabel(card, text=f"   Dirección: {address}",
                                 font=ctk.CTkFont("Courier New", 10),
                                 text_color=TEXT_SEC).pack(anchor="w", padx=10)
                    ctk.CTkLabel(card, text=f"   Semilla  : {frase}",
                                 font=ctk.CTkFont("Courier New", 10),
                                 text_color=TEXT_SEC).pack(anchor="w", padx=10, pady=(0,6))
                    _guardar_saldo_positivo(chain, frase, address, saldo)

                elif kind == "fin":
                    _, procesadas, validas, saldo_pos, elapsed = msg
                    pct = procesadas / self._total_perm
                    self.progress_bar.set(pct)
                    self._stat_procesadas.set(f"{procesadas:,}")
                    self._stat_validas.set(f"{validas:,}")
                    self._stat_saldo_pos.set(str(saldo_pos))
                    self._stat_pct.set(f"{pct*100:.4f}% completado")
                    self._log(f"✅ Finalizado — {procesadas:,} permutaciones en {elapsed:.1f}s")
                    self._log(f"   Válidas BIP39 : {validas:,}")
                    self._log(f"   Saldo positivo: {saldo_pos}")
                    self.btn_start.configure(state="normal")
                    self.btn_stop.configure(state="disabled")

        except queue.Empty:
            pass
        finally:
            self.after(100, self._poll_queue)


# ─── Entry point ──────────────────────────────────────────────────────────────

if __name__ == "__main__":
    app = MultiChainApp()
    app.mainloop()