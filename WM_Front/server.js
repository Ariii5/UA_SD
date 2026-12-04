// ============================================================
//  WM_Front - server.js
//  Servidor web del Front (Node.js + Express, como en el tutorial).
//
//  Hace tres cosas:
//   1. Sirve la página (carpeta public/).
//   2. GET /config.js: la configuración que necesita la página, sacada de
//      variables de entorno (nada escrito a mano en el HTML).
//   3. /api/...: reenvía las peticiones de la página a API_Central.
//      ¿Por qué no llama la página directamente a API_Central? Porque en
//      Railway la Central tiene contraseña (WM_PANEL_PASSWORD) y la página
//      tendría que llevarla dentro del JavaScript, a la vista de cualquiera.
//      Así la contraseña solo la conoce este servidor. Y de paso no hay
//      problemas de CORS: la página solo habla con su propio servidor.
//
//  Variables de entorno:
//    PORT               puerto (Railway lo pone solo; si no, 3000)
//    WM_API_URL         dirección de API_Central, p. ej. https://uasd-production-ac6b.up.railway.app
//                       (en local: http://127.0.0.1:8090)
//    WM_API_PASSWORD    contraseña de la Central (WM_PANEL_PASSWORD), si tiene
//    WM_FRONT_PASSWORD  opcional: si existe, el Front pide contraseña
//
//  Uso:  npm install   y luego   npm start
// ============================================================
const express = require("express");
const path = require("path");
const dns = require("dns");

// Node traduce "localhost" primero a la dirección IPv6 (::1), pero la Central
// (Python) solo escucha en IPv4. Así se prueba primero IPv4 y "localhost" funciona
dns.setDefaultResultOrder("ipv4first");

const app = express();
const port = process.env.PORT || 3000;
const API_URL = (process.env.WM_API_URL || "http://127.0.0.1:8090").replace(/\/+$/, "");
const API_PASSWORD = process.env.WM_API_PASSWORD || "";
const FRONT_PASSWORD = process.env.WM_FRONT_PASSWORD || "";
const TIEMPO_MAXIMO_API = 4000;   // ms esperando a API_Central antes de rendirse

// Cabecera Authorization (Basic) para la Central: "usuario:contraseña" en base64.
// La Central solo mira la contraseña
const AUTORIZACION_API = API_PASSWORD
  ? "Basic " + Buffer.from("front:" + API_PASSWORD).toString("base64")
  : null;

// ------------------------------------------------------------
//  Contraseña del propio Front (opcional)
// ------------------------------------------------------------
app.use((req, res, next) => {
  if (!FRONT_PASSWORD) return next();
  const cabecera = req.headers.authorization || "";
  const enviada = cabecera.startsWith("Basic ")
    ? Buffer.from(cabecera.slice(6), "base64").toString("utf8").split(":").slice(1).join(":")
    : "";
  if (enviada === FRONT_PASSWORD) return next();
  res.set("WWW-Authenticate", 'Basic realm="WM_Front"');
  res.status(401).send("Hace falta contraseña");
});

// ------------------------------------------------------------
//  1. La página
// ------------------------------------------------------------
app.use(express.static(path.join(__dirname, "public")));

// El navegador pide siempre un icono para la pestaña: no tenemos, contestamos "vacío"
app.get("/favicon.ico", (req, res) => res.status(204).send(""));

// ------------------------------------------------------------
//  2. Configuración para la página
// ------------------------------------------------------------
app.get("/config.js", (req, res) => {
  const config = {
    api: "/api",          // la página llama a /api/... y este servidor lo reenvía
    central: API_URL,     // solo para enseñarlo en el pie de página
    refresco: 1000,       // cada cuánto pide los datos (ms)
  };
  res.type("application/javascript");
  res.set("Cache-Control", "no-store");
  res.send("window.WM_CONFIG = " + JSON.stringify(config) + ";");
});

// ------------------------------------------------------------
//  3. Reenvío a API_Central:  /api/estaciones  ->  {WM_API_URL}/estaciones
// ------------------------------------------------------------
// express.raw guarda el cuerpo tal cual (Buffer) para reenviarlo sin tocarlo
app.use("/api", express.raw({ type: "*/*", limit: "10kb" }), async (req, res) => {
  const ruta = req.originalUrl.slice("/api".length) || "/";
  const cabeceras = { "Content-Type": "application/json" };
  if (AUTORIZACION_API) cabeceras["Authorization"] = AUTORIZACION_API;

  const opciones = { method: req.method, headers: cabeceras, signal: AbortSignal.timeout(TIEMPO_MAXIMO_API) };
  if (!["GET", "HEAD"].includes(req.method) && req.body && req.body.length) {
    opciones.body = req.body;
  }
  try {
    const respuesta = await fetch(API_URL + ruta, opciones);   // fetch viene con Node 18 o superior
    const texto = await respuesta.text();
    res.status(respuesta.status);
    res.type(respuesta.headers.get("content-type") || "application/json");
    res.set("Cache-Control", "no-store");
    res.send(texto);
  } catch (error) {
    // API_Central apagada, dirección mal o tarda demasiado
    res.status(502).json({ mensajes: ["No se puede conectar con API_Central (" + API_URL + ")"] });
  }
});

// ------------------------------------------------------------
//  Arrancar
// ------------------------------------------------------------
app.listen(port, () => {
  console.log(`[FRONT] Front de WaterManagement en http://localhost:${port}`);
  console.log(`[FRONT] API_Central: ${API_URL}` + (API_PASSWORD ? " (con contraseña)" : " (sin contraseña)"));
  if (FRONT_PASSWORD) console.log("[FRONT] El Front pide contraseña (WM_FRONT_PASSWORD)");
});
