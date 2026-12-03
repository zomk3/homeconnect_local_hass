import asyncio, json, logging
from unittest.mock import Mock
import pytest, yarl
from aiohttp import web
from custom_components import homeconnect_ws
from custom_components.homeconnect_ws import coordinator as co
from homeconnect_websocket import hc_socket, session
from .const import CONFIG_ENTRIES, DEVICE_DESCRIPTION
from . import setup_config_entry
from copy import deepcopy
EID="sensor.fake_brand_homeappliance_sensor"
SERV=[{"service":"ci","version":3},{"service":"ei","version":2}]
@pytest.mark.parametrize("x",[1])
async def test_e2e(hass, monkeypatch, patch_entity_description, socket_enabled, x):
    mode={"v":"silent"}; conns=[]
    async def h(req):
        ws=web.WebSocketResponse(autoping=False); await ws.prepare(req); conns.append(1)
        silent=mode["v"]=="silent"
        await ws.send_str(json.dumps({"sID":1,"msgID":1,"resource":"/ei/initialValues","version":2,"action":"POST","data":[{"edMsgID":10}]}))
        async for raw in ws:
            if raw.type.name=="PING":
                if not silent: await ws.pong(raw.data)
                continue
            if raw.type.name!="TEXT": continue
            m=json.loads(raw.data)
            if m["action"]!="GET": continue
            if silent and m["resource"].startswith("/ro/"): continue
            m["action"]="RESPONSE"
            m["data"]=SERV if m["resource"]=="/ci/services" else ([{"uid":102,"value":7}] if m["resource"]=="/ro/allMandatoryValues" else [])
            await ws.send_str(json.dumps(m))
        return ws
    app=web.Application(); app.add_routes([web.get("/homeconnect",h)]); r=web.AppRunner(app); await r.setup()
    site=web.TCPSite(r,"127.0.0.1",0); await site.start(); port=site._server.sockets[0].getsockname()[1]
    monkeypatch.setattr(hc_socket,"_make_url",lambda host,*,ssl: yarl.URL(f"ws://127.0.0.1:{port}/homeconnect"))
    async def wsc(self,*a,**k):
        import aiohttp
        if self._owned_session and self._session is None: self._session=aiohttp.ClientSession()
        return await self._session.ws_connect(self._url,heartbeat=2.0)
    monkeypatch.setattr(hc_socket.HCSocket,"_ws_connect",wsc)
    monkeypatch.setattr(session,"INITIAL_RECONNECT_DELAY",0.2); monkeypatch.setattr(session,"MAX_RECONNECT_DELAY",0.4)
    monkeypatch.setattr(session.HCSession.send_sync,"__defaults__",(2.0,))
    real=co.HomeAppliance
    monkeypatch.setattr(co,"HomeAppliance",lambda **k: real(**{**k,"psk64":None,"iv64":None}))
    monkeypatch.setattr(homeconnect_ws,"load_description",Mock(return_value=deepcopy(DEVICE_DESCRIPTION)))
    assert await setup_config_entry(hass,CONFIG_ENTRIES[0])
    c=CONFIG_ENTRIES[0].runtime_data.coordinator; seen=set(); sess=set(); st=set()
    async def watch(t):
        seen.clear(); sess.clear(); st.clear()
        end=hass.loop.time()+t
        while hass.loop.time()<end:
            await asyncio.sleep(0.02); seen.add(c.connected); sess.add(c.appliance.session.connected); st.add(hass.states.get(EID).state)
    await watch(12); print("RESULT silent: connections",len(conns),"session.connected",sess,"coordinator.connected",seen,"entity",st)
    silent=(set(seen),set(st))
    mode["v"]="ok"; await watch(8); print("RESULT back: coordinator",c.connected,"entity",hass.states.get(EID).state)
    back=(c.connected,hass.states.get(EID).state)
    mode["v"]="silent"; n=len(conns)
    for w in list(c.appliance.session._socket._websocket,) if False else []: pass
    await c.appliance.session._socket._websocket.close(); await watch(8); print("RESULT lost again (grace): connections",len(conns)-n,"coordinator",seen,"entity",st)
    await hass.config_entries.async_unload(CONFIG_ENTRIES[0].entry_id); await r.cleanup()
    print("RESULT tasks left", [t.get_name() for t in asyncio.all_tasks() if "load_values" in t.get_name()])
