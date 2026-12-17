"""Línea de comandos: ``evcharging <componente> [opciones]``.

Toda opción tiene su variable de entorno ``EVC_*`` (ver ``.env.example``); las
opciones de la línea de comandos tienen prioridad.
"""

from __future__ import annotations

import logging
import secrets
import sys
import threading
import time
from pathlib import Path
from typing import Annotated, Any

import typer
from rich.console import Console
from rich.table import Table

from evcharging import __version__
from evcharging.common.config import (
    CentralSettings,
    DriverSettings,
    EngineSettings,
    KafkaSettings,
    MonitorSettings,
    RegistrySettings,
    TLSSettings,
    WeatherSettings,
)
from evcharging.common.logging import setup_logging

app = typer.Typer(
    help="EVCharging Network: red distribuida de puntos de recarga.",
    no_args_is_help=True,
    add_completion=False,
)
pki_app = typer.Typer(help="Certificados TLS (CA propia).", no_args_is_help=True)
cp_app = typer.Typer(help="Gestión de credenciales de un CP en el Registry.", no_args_is_help=True)
app.add_typer(pki_app, name="pki")
app.add_typer(cp_app, name="cp")
console = Console()


def _given(**kwargs: Any) -> dict[str, Any]:
    return {k: v for k, v in kwargs.items() if v is not None}


def _logging(settings: Any) -> None:
    setup_logging(settings.log_level, settings.log_json)


def _serve_panel(app_: Any, host: str, port: int, title: str) -> None:
    """Sirve un panel web en segundo plano (HTTP; pensado para la red local)."""
    import uvicorn

    config = uvicorn.Config(app_, host=host, port=port, log_config=None, access_log=False)
    threading.Thread(target=uvicorn.Server(config).run, daemon=True, name="panel").start()
    console.print(f"{title}: [bold]http://{host}:{port}[/]")


@app.command()
def version() -> None:
    """Muestra la versión."""
    console.print(f"evcharging {__version__}")


@app.command()
def central(
    tcp_port: Annotated[int | None, typer.Option(help="Puerto de los Monitores (TLS)")] = None,
    http_port: Annotated[int | None, typer.Option(help="Puerto de la API y el panel")] = None,
    kafka: Annotated[str | None, typer.Option(help="Bootstrap de Kafka host:puerto")] = None,
    database_url: Annotated[str | None, typer.Option(help="URL de la base de datos")] = None,
) -> None:
    """Arranca la Central (núcleo, API REST y panel web)."""
    from evcharging.central.service import CentralService

    settings = CentralSettings(
        **_given(tcp_port=tcp_port, http_port=http_port, database_url=database_url)
    )
    _logging(settings)
    kafka_settings = KafkaSettings(**_given(bootstrap=kafka))
    CentralService(settings, kafka_settings, TLSSettings()).run()


@app.command()
def registry(
    port: Annotated[int | None, typer.Option(help="Puerto HTTPS")] = None,
    database_url: Annotated[str | None, typer.Option(help="URL de la base de datos")] = None,
) -> None:
    """Arranca el Registry (alta/baja/autenticación de CPs)."""
    from evcharging.registry.service import run

    settings = RegistrySettings(**_given(port=port, database_url=database_url))
    _logging(settings)
    run(settings, TLSSettings())


@app.command()
def engine(
    cp_id: Annotated[str | None, typer.Option(help="Identificador del CP")] = None,
    listen_port: Annotated[int | None, typer.Option(help="Puerto local para el Monitor")] = None,
    kafka: Annotated[str | None, typer.Option(help="Bootstrap de Kafka host:puerto")] = None,
    auto: Annotated[
        bool | None,
        typer.Option("--auto/--interactive", help="Simular conductores automáticamente"),
    ] = None,
    power_kw: Annotated[float | None, typer.Option(help="Potencia del cargador en kW")] = None,
    web_port: Annotated[
        int | None, typer.Option(help="Puerto del panel web del CP (desactivado si se omite)")
    ] = None,
    web_host: Annotated[str | None, typer.Option(help="Interfaz del panel web")] = None,
) -> None:
    """Arranca el Engine de un CP (simulador del hardware)."""
    from evcharging.common.bus import KafkaBus
    from evcharging.cp.engine import (
        Engine,
        EngineServer,
        SessionJournal,
        auto_driver,
        charging_loop,
        keyboard_loop,
    )

    s = EngineSettings(
        **_given(
            cp_id=cp_id,
            listen_port=listen_port,
            auto=auto,
            power_kw=power_kw,
            web_port=web_port,
            web_host=web_host,
        )
    )
    _logging(s)
    bus = KafkaBus(
        KafkaSettings(**_given(bootstrap=kafka)).client_config(), client_id=f"evc-engine-{s.cp_id}"
    )
    eng = Engine(
        s.cp_id,
        bus,
        SessionJournal(s.state_dir, s.cp_id),
        s.power_kw,
        s.time_acceleration,
        flush=lambda: bus.flush(5) == 0,
    )
    server = EngineServer(eng, s.listen_host, s.listen_port)
    stop = server.stop_event
    threading.Thread(target=server.serve_forever, daemon=True).start()
    threading.Thread(target=charging_loop, args=(eng, stop), daemon=True).start()
    if s.web_port is not None:
        from evcharging.cp.web import create_app as cp_panel

        panel = cp_panel(eng, monitor_info=lambda: {"connected": server.connected})
        _serve_panel(panel, s.web_host, s.web_port, f"Panel del CP {s.cp_id}")
    # Sin terminal (p. ej. en un contenedor) el teclado no sirve: el panel web lo sustituye.
    interactive = not s.auto and sys.stdin.isatty()
    if not interactive:
        if s.auto:
            threading.Thread(
                target=auto_driver,
                daemon=True,
                args=(eng, stop, s.auto_plug_delay_s, s.auto_charge_min_s, s.auto_charge_max_s),
            ).start()
        try:
            stop.wait()
        except KeyboardInterrupt:
            stop.set()
    else:
        try:
            keyboard_loop(eng, stop)
        except KeyboardInterrupt:
            stop.set()
    bus.close()


@app.command()
def monitor(
    cp_id: Annotated[str | None, typer.Option(help="Identificador del CP")] = None,
    location: Annotated[
        str | None, typer.Option(help="Ciudad del CP (alta en el Registry)")
    ] = None,
    engine_port: Annotated[int | None, typer.Option(help="Puerto del Engine")] = None,
    central_host: Annotated[str | None, typer.Option(help="Host de la Central")] = None,
    central_port: Annotated[int | None, typer.Option(help="Puerto TLS de la Central")] = None,
    registry_url: Annotated[str | None, typer.Option(help="URL del Registry")] = None,
) -> None:
    """Arranca el Monitor de un CP."""
    from evcharging.cp.monitor import Monitor, MonitorConfig
    from evcharging.cp.registry_client import CredentialStore, RegistryClient
    from evcharging.security.tls import client_context

    s = MonitorSettings(
        **_given(
            cp_id=cp_id,
            location=location,
            engine_port=engine_port,
            central_host=central_host,
            central_port=central_port,
            registry_url=registry_url,
        )
    )
    _logging(s)
    tls = TLSSettings()
    client_cert = (str(tls.cert), str(tls.key)) if tls.cert and tls.key else None
    central_tls = client_context(tls.ca, tls.cert, tls.key) if tls.ca else None
    if central_tls is None:
        logging.getLogger(__name__).warning("Sin EVC_TLS_CA: conexión con la Central SIN cifrar")
    Monitor(
        MonitorConfig(
            cp_id=s.cp_id,
            location=s.location,
            engine_host=s.engine_host,
            engine_port=s.engine_port,
            central_host=s.central_host,
            central_port=s.central_port,
            enrollment_key=s.enrollment_key.get_secret_value() if s.enrollment_key else None,
            heartbeat_interval_s=s.heartbeat_interval_s,
            auto_register=s.auto_register,
        ),
        RegistryClient(s.registry_url, tls.ca, client_cert=client_cert),
        CredentialStore(s.state_dir, s.cp_id),
        central_tls,
    ).run()


def _print_event(event: dict[str, Any]) -> None:
    kind = event.get("type")
    cp = event.get("cp_id")
    if kind == "authorized":
        console.print(
            f"[green]✔ Autorizado en {cp}[/] ({event.get('price_per_kwh')} €/kWh). "
            "Conecte el vehículo."
        )
    elif kind == "denied":
        console.print(f"[red]✘ Denegado en {cp}:[/] {event.get('reason')}")
    elif kind == "progress":
        console.print(f"  ⚡ {cp}: {event['energy_kwh']:.3f} kWh · {event['amount_eur']:.2f} €")
    elif kind == "incident":
        console.print(f"[red]⚠ {event.get('reason')}[/]")
    elif kind == "cancelled":
        console.print(f"[yellow]Reserva cancelada en {cp}:[/] {event.get('reason')}")
    elif kind == "ticket":
        table = Table(title=f"TICKET · {cp}", show_header=False)
        table.add_row("Sesión", str(event.get("id", ""))[:8])
        table.add_row("Energía", f"{event['energy_kwh']:.3f} kWh")
        table.add_row("Precio", f"{event['price_per_kwh']:.4f} €/kWh")
        table.add_row("Importe", f"[bold]{event['amount_eur']:.2f} €[/]")
        table.add_row("Estado", str(event.get("status")))
        if event.get("end_reason"):
            table.add_row("Motivo", str(event["end_reason"]))
        console.print(table)


@app.command()
def driver(
    driver_id: Annotated[str | None, typer.Option(help="Identificador del conductor")] = None,
    services: Annotated[Path | None, typer.Option(help="Fichero con un CP por línea")] = None,
    kafka: Annotated[str | None, typer.Option(help="Bootstrap de Kafka host:puerto")] = None,
    loop: Annotated[bool, typer.Option(help="Repetir el fichero indefinidamente")] = False,
    web_port: Annotated[int | None, typer.Option(help="Puerto del panel web del conductor")] = None,
    web_host: Annotated[str | None, typer.Option(help="Interfaz del panel web")] = None,
) -> None:
    """Aplicación del conductor (interactiva o con fichero de servicios)."""
    from evcharging.common.bus import KafkaBus
    from evcharging.driver.client import DriverClient, read_services

    s = DriverSettings(**_given(driver_id=driver_id, web_port=web_port, web_host=web_host))
    _logging(s)
    bus = KafkaBus(
        KafkaSettings(**_given(bootstrap=kafka)).client_config(),
        client_id=f"evc-driver-{s.driver_id}",
    )
    client = DriverClient(s.driver_id, bus, _print_event, s.central_timeout_s)
    client.start()
    console.print(f"Conductor [bold]{s.driver_id}[/] conectado a Kafka")
    if s.web_port is not None:
        from evcharging.driver.web import create_app as driver_panel

        panel = driver_panel(client, response_timeout_s=s.response_timeout_s)
        _serve_panel(panel, s.web_host, s.web_port, f"Panel del conductor {s.driver_id}")
        if services is None:
            try:
                threading.Event().wait()
            except KeyboardInterrupt:
                pass
            finally:
                client.close()
                bus.close()
            return
    deadline = time.monotonic() + 3 * s.central_timeout_s
    while not client.central_alive and time.monotonic() < deadline:
        time.sleep(0.5)
    if not client.central_alive:
        console.print("[red]Imposible conectar con la CENTRAL[/] (sin estado de la red)")
    elif services:
        while not client.available() and time.monotonic() < deadline:
            time.sleep(1)
    try:
        if services:
            cps = read_services(services)
            while True:
                client.run_services(
                    cps,
                    s.response_timeout_s,
                    s.pause_between_services_s,
                    lambda m: console.print(f"[cyan]{m}[/]"),
                )
                if not loop:
                    break
            console.print(f"{len(client.tickets)} tickets recibidos")
            return
        console.print(
            "Escriba el ID de un CP para pedir recarga, [bold]l[/] para listar "
            "los disponibles o [bold]q[/] para salir."
        )
        while True:
            line = input("> ").strip()
            if line.lower() == "q":
                break
            if line.lower() == "l" or not line:
                if not client.central_alive:
                    console.print("[red]Imposible conectar con la CENTRAL[/]")
                for cp in client.available():
                    console.print(
                        f"  {cp['cp_id']:<10} {cp['location']:<20} {cp['price_per_kwh']} €/kWh"
                    )
                continue
            mark = client.event_count()
            requested_at = client.request(line)
            if client.wait_final(line, s.response_timeout_s, mark, requested_at) is None:
                console.print("[red]Imposible conectar con la CENTRAL[/]")
    except (KeyboardInterrupt, EOFError):
        pass
    finally:
        client.close()
        bus.close()


@app.command()
def weather(
    central_url: Annotated[str | None, typer.Option(help="URL de la API de la Central")] = None,
    provider: Annotated[str | None, typer.Option(help="openweather o static")] = None,
) -> None:
    """Arranca el servicio de clima (Weather Control Office)."""
    from evcharging.weather.service import (
        CentralClient,
        OpenWeatherProvider,
        StaticProvider,
        WeatherOffice,
        WeatherProvider,
    )

    s = WeatherSettings(**_given(central_url=central_url, provider=provider))
    _logging(s)
    if s.weather_key is None:
        raise typer.BadParameter("Falta EVC_WEATHER_KEY (API key de clima de la Central)")
    source: WeatherProvider
    if s.provider == "openweather":
        if s.openweather_api_key is None:
            raise typer.BadParameter("Falta EVC_OPENWEATHER_API_KEY")
        source = OpenWeatherProvider(s.openweather_api_key.get_secret_value(), s.openweather_url)
    else:
        source = StaticProvider(s.static_file)
    office = WeatherOffice(
        CentralClient(s.central_url, s.weather_key.get_secret_value(), TLSSettings().ca),
        source,
        s.alert_below_c,
    )
    try:
        office.run(s.poll_interval_s)
    except KeyboardInterrupt:
        office.stop_event.set()


@app.command()
def migrate(
    database_url: Annotated[
        str, typer.Option(envvar="EVC_DATABASE_URL")
    ] = "sqlite:///evcharging.db",
) -> None:
    """Aplica las migraciones de la base de datos."""
    from evcharging.db.engine import upgrade

    upgrade(database_url)
    console.print("Base de datos al día")


@app.command()
def keys(
    out: Annotated[Path | None, typer.Option(help="Directorio donde escribir los secretos")] = None,
) -> None:
    """Genera los secretos del despliegue (master key y API keys)."""
    from evcharging.security.crypto import generate_key

    values = {
        "master_key": generate_key(),
        "operator_key": secrets.token_urlsafe(32),
        "enrollment_key": secrets.token_urlsafe(32),
        "weather_key": secrets.token_urlsafe(32),
    }
    if out is None:
        for name, value in values.items():
            console.print(f"EVC_{name.upper()}={value}")
        return
    out.mkdir(parents=True, exist_ok=True)
    for name, value in values.items():
        path = out / name
        if path.exists():
            console.print(f"{path} ya existe: se conserva")
            continue
        path.write_text(value + "\n", encoding="utf-8")
        path.chmod(0o600)
    console.print(f"Secretos en {out}/")


@pki_app.command("init")
def pki_init(
    out: Annotated[Path, typer.Option(help="Directorio de certificados")] = Path("certs"),
    server: Annotated[
        list[str] | None,
        typer.Option(
            help="nombre:host1,host2 (repetible). Ej.: central:central,localhost,192.168.1.10"
        ),
    ] = None,
    client: Annotated[list[str] | None, typer.Option(help="Certificado de cliente (mTLS)")] = None,
) -> None:
    """Crea la CA (si no existe) y los certificados indicados."""
    from evcharging.security import pki

    if not (out / "ca.pem").exists():
        pki.create_ca(out)
        console.print(f"CA creada en {out}/ca.pem")
    for spec in server or []:
        name, _, hosts = spec.partition(":")
        if (out / f"{name}.pem").exists():
            console.print(f"{name}.pem ya existe: se conserva")
            continue
        issued = pki.issue(out, name, hosts.split(",") if hosts else [name])
        console.print(f"Certificado de servidor {issued.cert}")
    for name in client or []:
        if (out / f"{name}.pem").exists():
            continue
        issued = pki.issue(out, name, client=True)
        console.print(f"Certificado de cliente {issued.cert}")


def _cp_context() -> tuple[MonitorSettings, Any, Any]:
    from evcharging.cp.registry_client import CredentialStore, RegistryClient

    s = MonitorSettings()  # type: ignore[call-arg]
    tls = TLSSettings()
    return s, RegistryClient(s.registry_url, tls.ca), CredentialStore(s.state_dir, s.cp_id)


@cp_app.command("location")
def cp_location(location: str) -> None:
    """Cambia la ubicación del CP en el Registry."""
    s, client, creds = _cp_context()
    client.change_location(s.cp_id, creds.load(), location)
    console.print(f"Ubicación de {s.cp_id}: {location}")


@cp_app.command("rotate-token")
def cp_rotate_token() -> None:
    """Sustituye el token del CP por uno nuevo."""
    s, client, creds = _cp_context()
    creds.save(client.rotate_token(s.cp_id, creds.load()))
    console.print(f"Token de {s.cp_id} renovado")


@cp_app.command("unregister")
def cp_unregister() -> None:
    """Da de baja el CP en el Registry y borra su token local."""
    s, client, creds = _cp_context()
    client.unregister(s.cp_id, creds.load())
    creds.delete()
    console.print(f"{s.cp_id} dado de baja")


if __name__ == "__main__":
    app()
