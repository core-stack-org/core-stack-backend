"use strict";

// The AOI portal: a small single-page app over /api/v2. Text from the API is
// always inserted as text (el() below), never as HTML.
(() => {
  const CONFIG = JSON.parse(document.getElementById("aoi-config").textContent);
  const API = CONFIG.api_base;
  const ACTIVE = new Set(["queued", "running"]);
  const STEP_TITLES = {
    aoi_overlap: "Villages and watersheds it overlaps",
    aoi_finalize: "Summary and manifest",
  };
  const CATEGORY_ORDER = ["land", "terrain", "soil", "water", "forest", "climate", "socio-economic", "other"];
  const view = document.getElementById("view");
  const state = { me: null, projects: [], aois: [], publicAois: [], datasetsPromise: null, guidePromise: null, pollTimer: null };

  // --- DOM ---------------------------------------------------------------------
  function el(tag, attrs, ...children) {
    const node = document.createElement(tag);
    for (const [key, value] of Object.entries(attrs || {})) {
      if (value === null || value === undefined || value === false) continue;
      if (key === "class") node.className = value;
      else if (key.startsWith("on")) node.addEventListener(key.slice(2), value);
      else if (value === true) node.setAttribute(key, "");
      else node.setAttribute(key, value);
    }
    for (const child of children.flat(Infinity)) {
      if (child === null || child === undefined || child === false) continue;
      node.append(child instanceof Node ? child : String(child));
    }
    return node;
  }

  function show(...nodes) {
    view.replaceChildren(...nodes.flat());
  }

  function chip(text, kind) {
    return el("span", { class: `chip ${kind || text}` }, text);
  }

  function alertBox(kind, text) {
    return el("div", { class: `alert ${kind}`, role: kind === "error" ? "alert" : "status" }, text);
  }

  // --- Formatting --------------------------------------------------------------------
  const fmt = {
    area(km2) {
      if (km2 === null || km2 === undefined) return "—";
      return km2 >= 1
        ? `${km2.toLocaleString(undefined, { maximumFractionDigits: 2 })} km²`
        : `${(km2 * 100).toLocaleString(undefined, { maximumFractionDigits: 1 })} ha`;
    },
    ha(value) {
      return `${Number(value).toLocaleString(undefined, { maximumFractionDigits: 1 })} ha`;
    },
    when(iso) {
      return iso ? new Date(iso).toLocaleString(undefined, { dateStyle: "medium", timeStyle: "short" }) : "—";
    },
    day(iso) {
      return iso ? new Date(iso).toLocaleDateString(undefined, { dateStyle: "medium" }) : "—";
    },
    bytes(n) {
      const units = ["B", "KB", "MB", "GB"];
      let i = 0;
      while (n >= 1024 && i < units.length - 1) { n /= 1024; i += 1; }
      return `${n.toFixed(i ? 1 : 0)} ${units[i]}`;
    },
    share(x) {
      if (x === null || x === undefined) return "—";
      const pct = x * 100;
      return `${pct < 1 ? pct.toFixed(2) : pct.toFixed(1)}%`;
    },
    took(start, end) {
      if (!start) return "";
      const seconds = Math.max(0, ((end ? new Date(end) : new Date()) - new Date(start)) / 1000);
      const whole = Math.round(seconds), minutes = Math.floor(whole / 60);
      if (whole < 60) return `${whole} s`;
      if (minutes < 60) return `${minutes} min ${whole % 60} s`;
      return `${Math.floor(minutes / 60)} h ${minutes % 60} min`;
    },
  };

  // --- API -----------------------------------------------------------------------
  function csrfToken() {
    const match = document.cookie.match(/(?:^|;\s*)aoi_csrftoken=([^;]+)/);
    return match ? decodeURIComponent(match[1]) : "";
  }

  async function api(path, { method = "GET", body, form } = {}) {
    const headers = { Accept: "application/json" };
    let payload;
    if (form) payload = form;
    else if (body !== undefined) {
      headers["Content-Type"] = "application/json";
      payload = JSON.stringify(body);
    }
    if (method !== "GET") headers["X-CSRFToken"] = csrfToken();
    const response = await fetch(API + path, { method, headers, body: payload, credentials: "same-origin" });
    let data = null;
    try { data = await response.json(); } catch (_) { /* empty body */ }
    if (!response.ok || (data && data.status === "error")) {
      const err = new Error((data && data.error_message) || `Request failed (${response.status})`);
      err.status = response.status;
      throw err;
    }
    return data ? data.data : null;
  }

  function datasets() {
    if (!state.datasetsPromise) {
      state.datasetsPromise = api("/datasets/").catch((err) => {
        state.datasetsPromise = null;
        throw err;
      });
    }
    return state.datasetsPromise;
  }

  function stepTitle(id, catalog) {
    return STEP_TITLES[id] || (catalog && catalog.layers[id] && catalog.layers[id].title) || id;
  }

  async function loadProjects() {
    state.projects = state.me ? await api("/projects/") : [];
  }

  async function loadAois() {
    const lists = state.me ? await api("/aois/") : { my_aois: [], public_aois: [] };
    state.aois = lists.my_aois;
    state.publicAois = lists.public_aois; // other users' only
  }

  // --- Account -----------------------------------------------------------------------
  function renderAccount() {
    const box = document.getElementById("account");
    document.getElementById("nav").hidden = !state.me;
    if (!state.me) {
      box.replaceChildren();
      return;
    }
    box.replaceChildren(
      el("span", {}, state.me.email),
      el("button", { type: "button", onclick: signOut }, "Sign out"),
    );
  }

  async function signIn(path, body, errorBox) {
    try {
      state.me = await api(path, { method: "POST", body });
      await Promise.all([loadProjects(), loadAois()]);
      renderAccount();
      route();
    } catch (err) {
      if (errorBox) errorBox.replaceChildren(alertBox("error", err.message));
    }
  }

  async function signOut() {
    await api("/auth/logout/", { method: "POST" }).catch(() => null);
    state.me = null;
    state.projects = [];
    state.aois = [];
    state.publicAois = [];
    renderAccount();
    location.hash = "#/";
    route();
  }

  function mountGoogle(container, errorBox) {
    if (!CONFIG.google_client_id) return;
    const init = () => {
      google.accounts.id.initialize({
        client_id: CONFIG.google_client_id,
        callback: (response) => signIn("/auth/google/", { credential: response.credential }, errorBox),
      });
      google.accounts.id.renderButton(container, { theme: "outline", size: "large", shape: "pill", text: "signin_with" });
    };
    if (window.google && window.google.accounts) init();
    else window.onGoogleLibraryLoad = init;
  }

  // --- Router --------------------------------------------------------------------------
  function setActiveNav(name) {
    for (const link of document.querySelectorAll("#nav a")) {
      link.classList.toggle("active", link.dataset.route === name);
    }
  }

  function route() {
    clearInterval(state.pollTimer);
    state.pollTimer = null;
    const parts = (location.hash.replace(/^#/, "") || "/").split("/").filter(Boolean);
    const page = parts[0] || "home";
    setActiveNav(page === "aoi" ? "home" : page);
    if (page === "aoi" && parts[1]) return showAoi(parts[1]);
    if (page === "api") return showApiGuide(parts[1]);
    if (!state.me) return showLanding();
    if (page === "keys") return showKeys();
    return showHome();
  }

  // --- Landing -------------------------------------------------------------------------
  function showLanding() {
    const errorBox = el("div");
    const signInCard = el("div", { class: "card stack" },
      el("h2", {}, "Sign in"),
      el("p", { class: "muted small" }, "Use your Google account. New AOIs are public unless you choose private."),
    );
    if (CONFIG.google_client_id) {
      const holder = el("div");
      signInCard.append(holder);
      mountGoogle(holder, errorBox);
    }
    if (CONFIG.dev_login) {
      const email = el("input", { type: "email", name: "email", required: true, placeholder: "you@example.org", autocomplete: "email" });
      signInCard.append(el("form", {
        class: "stack",
        onsubmit: (event) => {
          event.preventDefault();
          signIn("/auth/dev/", { email: email.value }, errorBox);
        },
      },
      el("div", {}, el("label", {}, "Email (local testing only)"), email),
      el("button", { class: "primary", type: "submit" }, "Sign in")));
    }
    if (!CONFIG.google_client_id && !CONFIG.dev_login) {
      signInCard.append(alertBox("warn", "Sign-in is not configured on this server."));
    }
    signInCard.append(errorBox);

    const limits = CONFIG.limits;
    show(
      el("section", { class: "hero" },
        el("div", {},
          el("h1", {}, "CoRE Stack data for your own area"),
          el("p", {},
            "Upload the boundary of a landscape, a watershed or a project area anywhere in India. ",
            "We cut the CoRE Stack layers to it — land use, terrain, soils, water, forests — ",
            "and tell you which villages and micro-watersheds it covers."),
          el("p", { class: "small" }, el("a", { href: "#/api" }, "Use it from scripts with an API key →"))),
        signInCard),
      el("section", { class: "steps" },
        el("div", { class: "card" },
          el("h2", {}, el("span", { class: "num" }, "1"), "Upload a boundary"),
          el("p", { class: "muted small" },
            `GeoJSON, KML or KMZ from Google Earth, a zipped shapefile or a GeoPackage, up to ${limits.max_upload_mb} MB. `,
            `Areas from ${limits.min_area_ha} ha to ${limits.max_area_sqkm.toLocaleString()} km².`)),
        el("div", { class: "card" },
          el("h2", {}, el("span", { class: "num" }, "2"), "Pick datasets"),
          el("p", { class: "muted small" },
            "Choose layers and years. Everything is computed on CoRE Stack's own servers from its pan-India base layers.")),
        el("div", { class: "card" },
          el("h2", {}, el("span", { class: "num" }, "3"), "Download"),
          el("p", { class: "muted small" },
            "Cloud-optimised GeoTIFFs, GeoPackages and tables, each with a STAC record, from the portal or the API."))),
    );
  }

  // --- Home: AOI list and the new-AOI form ------------------------------------------------
  function aoiItem(a, activeUid, note) {
    return el("li", {},
      el("a", { href: `#/aoi/${a.uid}`, class: a.uid === activeUid ? "active" : null },
        el("div", { class: "row spread" }, el("strong", {}, a.name), chip(a.status)),
        el("div", { class: "meta" }, `${fmt.area(a.area_sqkm)} · ${fmt.day(a.created_at)}`, note)));
  }

  function sidebar(activeUid) {
    return el("div", {}, yourAois(activeUid), publicAois(activeUid));
  }

  function publicAois(activeUid) {
    const list = el("ul", { class: "aoi-list scroll" });
    const search = el("input", { type: "search", placeholder: "Find by name", "aria-label": "Find a public AOI by name" });
    const fill = () => {
      const text = search.value.trim().toLowerCase();
      const items = state.publicAois.filter((a) => a.name.toLowerCase().includes(text));
      list.replaceChildren(...items.map((a) => aoiItem(a, activeUid)));
      if (!items.length) list.append(el("li", { class: "muted small" }, text ? "No public AOI has that name." : "No one else has made an AOI public yet."));
    };
    search.addEventListener("input", fill);
    fill();
    return el("aside", { class: "card stack" },
      el("h2", {}, "Public AOIs"),
      el("p", { class: "muted small" }, "Shared by other users, for you to view and download."),
      state.publicAois.length > 10 ? search : null,
      list);
  }

  function yourAois(activeUid) {
    const filter = el("select", { "aria-label": "Filter by project" },
      el("option", { value: "" }, "All projects"),
      el("option", { value: "-" }, "No project"),
      state.projects.map((p) => el("option", { value: p.uid }, p.name)));
    const list = el("ul", { class: "aoi-list" });

    const fill = () => {
      const chosen = filter.value;
      const items = state.aois.filter((a) => !chosen || (chosen === "-" ? !a.project : a.project === chosen));
      list.replaceChildren(...items.map((a) => aoiItem(a, activeUid, a.visibility === "public" ? " · public" : null)));
      if (!items.length) list.append(el("li", { class: "muted small" }, "No AOIs yet."));
    };
    filter.addEventListener("change", fill);
    fill();

    return el("aside", { class: "card stack" },
      el("div", { class: "row spread" }, el("h2", {}, "Your AOIs"), el("a", { class: "button", href: "#/" }, "+ New")),
      state.projects.length ? filter : null,
      list);
  }

  async function showHome() {
    show(el("div", { class: "grid" }, sidebar(null), el("section", { class: "card" }, el("p", { class: "muted" }, "Loading datasets…"))));
    let catalog;
    try {
      catalog = await datasets();
    } catch (err) {
      show(el("div", { class: "grid" }, sidebar(null), el("section", { class: "card" }, alertBox("error", err.message))));
      return;
    }
    show(el("div", { class: "grid" }, sidebar(null), newAoiForm(catalog)));
  }

  function newAoiForm(catalog) {
    const limits = CONFIG.limits;
    const errorBox = el("div");
    const name = el("input", { type: "text", name: "name", maxlength: "200", placeholder: "e.g. Mandalgarh pilot" });

    const project = el("select", { name: "project" },
      el("option", { value: "" }, "No project"),
      state.projects.filter((p) => p.role === "owner" || p.role === "editor").map((p) => el("option", { value: p.uid }, p.name)),
      el("option", { value: "__new" }, "+ New project…"));
    project.addEventListener("change", async () => {
      if (project.value !== "__new") return;
      const projectName = (window.prompt("Name of the new project") || "").trim();
      if (!projectName) { project.value = ""; return; }
      try {
        const created = await api("/projects/", { method: "POST", body: { name: projectName } });
        state.projects.unshift(created);
        project.insertBefore(el("option", { value: created.uid }, created.name), project.lastElementChild);
        project.value = created.uid;
      } catch (err) {
        project.value = "";
        errorBox.replaceChildren(alertBox("error", err.message));
      }
    });

    // Boundary: a file, or pasted GeoJSON.
    const file = el("input", { type: "file", name: "file", accept: ".geojson,.json,.kml,.kmz,.zip,.gpkg" });
    const pasted = el("textarea", { name: "geometry", placeholder: '{"type": "Polygon", "coordinates": [...]}' });
    const previewNode = el("div", { class: "map preview", tabindex: "0", "aria-label": "Preview of the boundary on satellite imagery" });
    const previewNote = el("p", { class: "map-note" }, "Choose a file or paste GeoJSON to see it here.");
    let preview = null;
    requestAnimationFrame(() => { preview = createMap(previewNode); if (!preview) previewNode.hidden = true; });
    const showPreview = (features, note) => {
      if (preview) showFeatures(preview, features);
      previewNote.textContent = note;
    };
    file.addEventListener("change", async () => {
      const chosen = file.files[0];
      if (!chosen) { showPreview([], "Choose a file or paste GeoJSON to see it here."); return; }
      const suffix = chosen.name.toLowerCase().split(".").pop();
      if (!["kml", "geojson", "json"].includes(suffix) || chosen.size > limits.max_upload_mb * 1024 * 1024) {
        showPreview([], "No preview for this file; the boundary is checked when you compute.");
        return;
      }
      try {
        const text = await chosen.text();
        const features = suffix === "kml" ? readKML(text) : readGeoJSON(JSON.parse(text));
        showPreview(features, `${features.length} shape(s) in the file. Pins and open lines are ignored.`);
      } catch (_) {
        showPreview([], "This file could not be previewed; the boundary is checked when you compute.");
      }
    });
    let pasteTimer = null;
    pasted.addEventListener("input", () => {
      clearTimeout(pasteTimer);
      pasteTimer = setTimeout(() => {
        try {
          const features = readGeoJSON(JSON.parse(pasted.value));
          showPreview(features, `${features.length} shape(s) pasted.`);
        } catch (_) {
          showPreview([], pasted.value.trim() ? "Not valid GeoJSON yet." : "Choose a file or paste GeoJSON to see it here.");
        }
      }, 400);
    });
    const filePane = el("div", {}, file, el("p", { class: "muted small" }, `GeoJSON, KML or KMZ (e.g. from Google Earth), zipped shapefile (.shp, .shx, .dbf, .prj) or GeoPackage; up to ${limits.max_upload_mb} MB.`));
    const pastePane = el("div", { hidden: true }, pasted);
    let mode = "file";
    const tabFile = el("button", { type: "button", class: "active" }, "Upload a file");
    const tabPaste = el("button", { type: "button" }, "Paste GeoJSON");
    const setMode = (next) => {
      mode = next;
      tabFile.classList.toggle("active", next === "file");
      tabPaste.classList.toggle("active", next === "paste");
      filePane.hidden = next !== "file";
      pastePane.hidden = next !== "paste";
    };
    tabFile.addEventListener("click", () => setMode("file"));
    tabPaste.addEventListener("click", () => setMode("paste"));

    // Visibility.
    const visibility = el("fieldset", {},
      el("legend", {}, "Who can see it"),
      el("label", { class: "check" }, el("input", { type: "radio", name: "visibility", value: "private" }),
        el("span", {}, "Private ", el("span", { class: "muted small" }, "— you and your project's members"))),
      el("label", { class: "check" }, el("input", { type: "radio", name: "visibility", value: "public", checked: true }),
        el("span", {}, "Public ", el("span", { class: "muted small" }, "— listed for everyone who signs in, and open to anyone with the link"))));

    // Datasets, grouped by category.
    const layers = Object.values(catalog.layers);
    const groups = {};
    for (const layer of layers) (groups[layer.category] = groups[layer.category] || []).push(layer);
    const categories = Object.keys(groups).sort((a, b) => {
      const ia = CATEGORY_ORDER.indexOf(a), ib = CATEGORY_ORDER.indexOf(b);
      return (ia < 0 ? 99 : ia) - (ib < 0 ? 99 : ib) || a.localeCompare(b);
    });
    const boxes = [];
    const groupNodes = categories.map((category) => el("div", { class: "dataset-group" },
      el("h4", {}, category),
      groups[category].sort((a, b) => a.title.localeCompare(b.title)).map((layer) => {
        const missing = layer.available === false;
        const box = el("input", { type: "checkbox", name: "datasets", value: layer.id, disabled: missing, checked: !missing });
        boxes.push(box);
        const years = layer.years && layer.years.length
          ? ` ${layer.years[0]}–${layer.years[layer.years.length - 1]}` : "";
        return el("label", { class: "check" }, box,
          el("span", {}, layer.title, el("span", { class: "muted small" }, missing ? " — not on this server" : years)));
      })));
    const allToggle = el("button", { type: "button", class: "link small" }, "Clear all");
    allToggle.addEventListener("click", () => {
      const anyChecked = boxes.some((b) => b.checked);
      for (const b of boxes) if (!b.disabled) b.checked = !anyChecked;
      allToggle.textContent = anyChecked ? "Select all" : "Clear all";
    });

    // Years (only yearly datasets use them).
    const allYears = [...new Set(layers.flatMap((l) => l.years || []))].sort();
    const yearSelect = (label, nameAttr) => el("div", {},
      el("label", {}, label),
      el("select", { name: nameAttr }, el("option", { value: "" }, "All"), allYears.map((y) => el("option", { value: y }, y))));
    const startYear = yearSelect("From year", "start_year");
    const endYear = yearSelect("To year", "end_year");

    const submit = el("button", { class: "primary", type: "submit" }, "Compute");
    const form = el("form", { class: "stack" },
      el("div", {}, el("label", {}, "Name"), name),
      el("div", {}, el("label", {}, "Project"), project),
      el("div", {}, el("label", {}, "Boundary"), el("div", { class: "tabs" }, tabFile, tabPaste), filePane, pastePane,
        previewNode, previewNote),
      visibility,
      el("fieldset", {},
        el("legend", {}, "Datasets"),
        el("div", { class: "row spread small" }, el("span", { class: "muted" }, "Unchecked layers are skipped."), allToggle),
        el("div", { class: "datasets" }, groupNodes)),
      allYears.length ? el("div", { class: "row" }, startYear, endYear,
        el("p", { class: "muted small" }, "Years apply to yearly layers such as land use.")) : null,
      errorBox,
      el("div", { class: "row" }, submit,
        el("span", { class: "muted small" }, `Up to ${limits.daily_quota} new AOIs a day, ${limits.active_quota} running at once.`)));

    form.addEventListener("submit", async (event) => {
      event.preventDefault();
      errorBox.replaceChildren();
      const chosen = boxes.filter((b) => b.checked).map((b) => b.value);
      if (!chosen.length) { errorBox.append(alertBox("error", "Pick at least one dataset.")); return; }
      const fields = {
        name: name.value.trim(),
        project: project.value === "__new" ? "" : project.value,
        visibility: form.querySelector("input[name=visibility]:checked").value,
        start_year: startYear.querySelector("select").value,
        end_year: endYear.querySelector("select").value,
      };
      let request;
      if (mode === "file") {
        if (!file.files.length) { errorBox.append(alertBox("error", "Choose a file to upload.")); return; }
        const data = new FormData();
        data.append("file", file.files[0]);
        for (const [key, value] of Object.entries(fields)) data.append(key, value);
        for (const id of chosen) data.append("datasets", id);
        request = { method: "POST", form: data };
      } else {
        let geometry;
        try { geometry = JSON.parse(pasted.value); } catch (_) {
          errorBox.append(alertBox("error", "The pasted text is not valid JSON."));
          return;
        }
        request = { method: "POST", body: { ...fields, geometry, datasets: chosen } };
      }
      submit.disabled = true;
      submit.textContent = "Checking the boundary…";
      try {
        const result = await api("/aois/", request);
        await loadAois();
        const notes = [];
        if (result.duplicate) notes.push("You already have this boundary; here is the existing AOI.");
        if (result.repaired) notes.push("The boundary had invalid rings and was repaired before computing.");
        if (result.ignored_features) notes.push(`${result.ignored_features} pin(s) or open line(s) in the file were not part of the boundary and were ignored.`);
        if (notes.length) sessionStorage.setItem("aoi-notice", notes.join(" "));
        location.hash = `#/aoi/${result.aoi.uid}`;
      } catch (err) {
        errorBox.append(alertBox("error", err.message));
        submit.disabled = false;
        submit.textContent = "Compute";
      }
    });

    return el("section", { class: "card stack" },
      el("h2", {}, "New AOI"),
      el("p", { class: "muted small" },
        "Draw or export your boundary in any GIS tool. It must lie in India and cover ",
        `${limits.min_area_ha} ha to ${limits.max_area_sqkm.toLocaleString()} km².`),
      form);
  }

  // --- Maps (OpenLayers over satellite tiles) ---------------------------------------------
  const INDIA = { center: [78.9, 22.5], zoom: 4.3 };

  function boundaryStyle() {
    const yellow = "#ffd60a";
    return [
      new ol.style.Style({ stroke: new ol.style.Stroke({ color: "rgba(0, 0, 0, 0.55)", width: 5 }) }),
      new ol.style.Style({
        stroke: new ol.style.Stroke({ color: yellow, width: 2.5 }),
        fill: new ol.style.Fill({ color: "rgba(255, 214, 10, 0.12)" }),
        image: new ol.style.Circle({
          radius: 5,
          fill: new ol.style.Fill({ color: yellow }),
          stroke: new ol.style.Stroke({ color: "#000", width: 1 }),
        }),
      }),
    ];
  }

  // A map in `target` (already in the page); null when OpenLayers did not load.
  function createMap(target) {
    if (!window.ol) return null;
    const source = new ol.source.Vector();
    const map = new ol.Map({
      target,
      layers: [
        new ol.layer.Tile({
          source: new ol.source.XYZ({
            url: CONFIG.basemap.url,
            attributions: CONFIG.basemap.attribution,
            maxZoom: 20,
          }),
        }),
        new ol.layer.Vector({ source, style: boundaryStyle() }),
      ],
      view: new ol.View({ center: ol.proj.fromLonLat(INDIA.center), zoom: INDIA.zoom, maxZoom: 20 }),
      // Scrolling the page never zooms the map until it is clicked.
      interactions: ol.interaction.defaults.defaults({ onFocusOnly: true }),
      controls: ol.control.defaults.defaults({ attributionOptions: { collapsible: false } })
        .extend([new ol.control.ScaleLine(), new ol.control.FullScreen()]),
    });
    return { map, source };
  }

  function showFeatures(handle, features) {
    handle.source.clear();
    if (!features.length) {
      handle.map.getView().animate({ center: ol.proj.fromLonLat(INDIA.center), zoom: INDIA.zoom, duration: 0 });
      return;
    }
    handle.source.addFeatures(features);
    handle.map.getView().fit(handle.source.getExtent(), { padding: [40, 40, 40, 40], maxZoom: 17 });
  }

  function readGeoJSON(object) {
    return new ol.format.GeoJSON().readFeatures(object, { featureProjection: "EPSG:3857" });
  }

  function readKML(text) {
    return new ol.format.KML({ extractStyles: false, showPointNames: false })
      .readFeatures(text, { featureProjection: "EPSG:3857" });
  }

  // The AOI on satellite imagery; the plain outline if the map cannot load.
  function mountAoiMap(node, geometry) {
    try {
      const handle = geometry && createMap(node);
      if (!handle) throw new Error("no map");
      showFeatures(handle, readGeoJSON(geometry));
    } catch (_) {
      node.replaceWith(outline(geometry));
    }
  }

  // --- AOI detail ------------------------------------------------------------------------
  function outline(geometry) {
    const NS = "http://www.w3.org/2000/svg";
    const svg = document.createElementNS(NS, "svg");
    svg.setAttribute("class", "outline");
    svg.setAttribute("role", "img");
    svg.setAttribute("aria-label", "Outline of the AOI");
    if (!geometry) return svg;
    const polygons = geometry.type === "Polygon" ? [geometry.coordinates] : geometry.coordinates;
    let minX = Infinity, minY = Infinity, maxX = -Infinity, maxY = -Infinity;
    for (const polygon of polygons) for (const ring of polygon) for (const [x, y] of ring) {
      minX = Math.min(minX, x); maxX = Math.max(maxX, x);
      minY = Math.min(minY, y); maxY = Math.max(maxY, y);
    }
    const kx = Math.cos(((minY + maxY) / 2) * Math.PI / 180);
    const width = (maxX - minX) * kx, height = maxY - minY;
    const pad = Math.max(width, height) * 0.06 || 0.001;
    const d = polygons.map((polygon) => polygon.map((ring) =>
      "M" + ring.map(([x, y]) => `${((x - minX) * kx).toFixed(6)} ${(maxY - y).toFixed(6)}`).join("L") + "Z").join("")).join("");
    svg.setAttribute("viewBox", `${-pad} ${-pad} ${width + 2 * pad} ${height + 2 * pad}`);
    svg.setAttribute("preserveAspectRatio", "xMidYMid meet");
    const path = document.createElementNS(NS, "path");
    path.setAttribute("d", d);
    svg.append(path);
    return svg;
  }

  function fact(value, key) {
    return el("div", { class: "fact" }, el("div", { class: "v" }, value), el("div", { class: "k" }, key));
  }

  function runCard(status, catalog) {
    const run = status.run;
    if (!run) return el("section", { class: "card" }, el("h3", {}, "Computation"), el("p", { class: "muted" }, "No run yet."));
    const { done, total } = run.progress;
    return el("section", { class: "card stack" },
      el("div", { class: "row spread" },
        el("h3", {}, "Computation"),
        el("span", { class: "muted small" }, `${done} of ${total} steps · started ${fmt.when(run.started_at || run.created_at)}`,
          run.started_at && run.ended_at ? [" · took ", el("strong", {}, fmt.took(run.started_at, run.ended_at))] : null)),
      el("div", { class: "progress", role: "progressbar", "aria-valuemin": "0", "aria-valuemax": String(total), "aria-valuenow": String(done) },
        el("div", { style: `width: ${total ? (100 * done) / total : 0}%` })),
      run.message ? alertBox(run.state === "failed" ? "error" : "warn", run.message) : null,
      el("table", {},
        el("thead", {}, el("tr", {}, el("th", {}, "Step"), el("th", {}, "State"), el("th", {}, "Notes"), el("th", { class: "num" }, "Time"))),
        el("tbody", {}, run.steps.map((step) => el("tr", {},
          el("td", {}, stepTitle(step.dataset, catalog)),
          el("td", {}, chip(step.state)),
          el("td", { class: "muted small" }, step.message || ""),
          el("td", { class: "num muted small", "data-start": step.started_at && !step.ended_at ? step.started_at : null },
            fmt.took(step.started_at, step.ended_at)))))));
  }

  // navigator.clipboard exists only on https and localhost; the portal is
  // also opened over plain http (act4dws11:8810), where execCommand still works.
  async function copyText(text) {
    if (navigator.clipboard && window.isSecureContext) {
      try {
        await navigator.clipboard.writeText(text);
        return true;
      } catch (_) { /* fall through */ }
    }
    const active = document.activeElement;
    const area = el("textarea", { readonly: true, "aria-hidden": "true", style: "position: fixed; top: 0; left: 0; width: 1px; height: 1px; opacity: 0;" });
    area.value = text;
    document.body.append(area);
    area.focus({ preventScroll: true });
    area.select();
    area.setSelectionRange(0, text.length);
    let copied = false;
    try {
      copied = document.execCommand("copy");
    } catch (_) { /* not allowed */ }
    area.remove();
    if (active && active.focus) active.focus({ preventScroll: true });
    return copied;
  }

  function selectText(node) {
    const range = document.createRange();
    range.selectNodeContents(node);
    const selection = window.getSelection();
    selection.removeAllRanges();
    selection.addRange(range);
  }

  // One click copies. If the browser refuses, target (the element showing the
  // text) is selected so Ctrl+C copies it.
  function copyButton(text, { label = "Copy", target = null, small = true } = {}) {
    const button = el("button", { type: "button", class: small ? "small" : null }, label);
    let reset;
    button.addEventListener("click", async () => {
      clearTimeout(reset);
      if (await copyText(text)) {
        button.textContent = "Copied";
      } else {
        if (target) selectText(target);
        button.textContent = target ? "Press Ctrl+C" : "Copy failed";
      }
      reset = setTimeout(() => { button.textContent = label; }, 2500);
    });
    return button;
  }

  function placeCard(aoi) {
    const details = aoi.details || {};
    const villages = details.villages || {};
    const watersheds = details.watersheds || {};
    const admin = (details.admin || []).slice(0, 12);
    if (!villages.count && !watersheds.count && !admin.length) return null;
    return el("section", { class: "card stack" },
      el("h3", {}, "Where it is"),
      el("div", { class: "facts" },
        fact(villages.available === false ? "—" : (villages.count ?? "—"), "villages overlapped"),
        fact(villages.covered_share !== undefined ? fmt.share(villages.covered_share) : "—", "of the AOI inside village boundaries"),
        fact(watersheds.available === false ? "—" : (watersheds.count ?? "—"), "micro-watersheds overlapped")),
      admin.length ? el("table", {},
        el("thead", {}, el("tr", {}, el("th", {}, "State"), el("th", {}, "District"), el("th", {}, "Tehsil"), el("th", { class: "num" }, "Share of AOI"))),
        el("tbody", {}, admin.map((row) => el("tr", {},
          el("td", {}, row.state || "—"), el("td", {}, row.district || "—"), el("td", {}, row.tehsil || "—"),
          el("td", { class: "num" }, fmt.share(row.share_of_aoi)))))) : null);
  }

  function filesCard(layers, catalog) {
    const byDataset = {};
    for (const f of layers.files) (byDataset[f.dataset] = byDataset[f.dataset] || []).push(f);
    const ids = Object.keys(byDataset);
    const total = layers.files.reduce((sum, f) => sum + (f.size_bytes || 0), 0);
    return el("section", { class: "card stack" },
      el("div", { class: "row spread" }, el("h3", {}, "Files"),
        el("span", { class: "muted small" }, `${layers.files.length} files · ${fmt.bytes(total)}`)),
      layers.files.length ? el("div", { class: "row" },
        layers.excel_url
          ? el("a", { class: "button primary", href: layers.excel_url, download: "" }, "Excel summary (.xlsx)")
          : el("span", { class: "muted small" }, "The Excel summary is written when the run finishes."),
        el("a", { class: "button", href: layers.zip_url, download: "" }, "Download all (.zip)")) : null,
      ids.length ? el("table", {},
        el("thead", {}, el("tr", {}, el("th", {}, "Dataset"), el("th", {}, "File"), el("th", {}, "Year"), el("th", { class: "num" }, "Size"), el("th", {}, ""))),
        el("tbody", {}, ids.flatMap((id) => byDataset[id].map((f, i) => el("tr", {},
          el("td", {}, i === 0 ? stepTitle(id, catalog) : ""),
          el("td", {}, f.name, " ", el("span", { class: "muted small" }, f.kind)),
          el("td", {}, f.year || ""),
          el("td", { class: "num" }, fmt.bytes(f.size_bytes)),
          el("td", {}, el("a", { href: f.download_url, download: "" }, "Download")))))))
        : el("p", { class: "muted" }, "Files appear here as each step finishes."));
  }

  function actions(aoi) {
    if (!aoi.can_edit) return null;
    const rename = el("button", { type: "button" }, "Rename");
    rename.addEventListener("click", async () => {
      const next = (window.prompt("New name", aoi.name) || "").trim();
      if (!next || next === aoi.name) return;
      await guarded(() => api(`/aois/${aoi.uid}/`, { method: "PATCH", body: { name: next } }));
    });
    const makePublic = aoi.visibility === "private";
    const visibility = el("button", { type: "button" }, makePublic ? "Make public" : "Make private");
    visibility.addEventListener("click", async () => {
      if (makePublic && !window.confirm("It will be listed for everyone who signs in, and anyone with the link can see it and download its files. Continue?")) return;
      await guarded(() => api(`/aois/${aoi.uid}/`, { method: "PATCH", body: { visibility: makePublic ? "public" : "private" } }));
    });
    const rerun = el("button", { type: "button", disabled: ACTIVE.has(aoi.status) }, "Recompute");
    rerun.addEventListener("click", async () => {
      await guarded(() => api(`/aois/${aoi.uid}/refresh/`, { method: "POST", body: {} }));
    });
    const remove = el("button", { type: "button", class: "danger" }, "Delete");
    remove.addEventListener("click", async () => {
      if (!window.confirm(`Delete “${aoi.name}” and its files?`)) return;
      try {
        await api(`/aois/${aoi.uid}/`, { method: "DELETE" });
        await loadAois();
        location.hash = "#/";
      } catch (err) {
        window.alert(err.message);
      }
    });
    return el("div", { class: "row" }, rename, visibility, rerun, remove);
  }

  async function guarded(call) {
    try {
      await call();
      await loadAois();
      route();
    } catch (err) {
      window.alert(err.message);
    }
  }

  async function showAoi(uid) {
    const layout = (content) => (state.me ? el("div", { class: "grid" }, sidebar(uid), content) : content);
    show(layout(el("section", { class: "card" }, el("p", { class: "muted" }, "Loading…"))));
    let aoi, status, layers;
    try {
      [aoi, status, layers] = await Promise.all([
        api(`/aois/${uid}/`), api(`/aois/${uid}/status/`), api(`/aois/${uid}/layers/`),
      ]);
    } catch (err) {
      const message = err.status === 404 ? "This AOI does not exist, or you do not have access to it." : err.message;
      show(layout(el("section", { class: "card stack" }, alertBox("error", message),
        state.me ? null : el("p", {}, el("a", { href: "#/" }, "Sign in"), " to see your own AOIs."))));
      return;
    }
    const catalog = await datasets().catch(() => null);
    const notice = sessionStorage.getItem("aoi-notice");
    sessionStorage.removeItem("aoi-notice");

    let runNode = runCard(status, catalog);
    let filesNode = filesCard(layers, catalog);
    let statusChip = chip(aoi.status);
    const mapNode = el("div", { class: "map", tabindex: "0", "aria-label": "Map of the AOI on satellite imagery" });
    const shareLink = `${location.origin}${location.pathname}#/aoi/${aoi.uid}`;
    const uidNode = el("code", {}, aoi.uid);

    const header = el("section", { class: "card stack" },
      notice ? alertBox("ok", notice) : null,
      el("div", { class: "row spread" },
        el("div", { class: "stack" },
          el("h1", {}, aoi.name),
          el("div", { class: "idline" },
            el("span", { class: "muted small" }, "AOI UID"), uidNode, copyButton(aoi.uid, { target: uidNode }),
            aoi.project ? [el("span", { class: "muted small" }, "Project"), el("code", {}, aoi.project)] : null),
          el("div", { class: "row" }, statusChip, chip(aoi.visibility, aoi.visibility === "public" ? "public" : ""))),
        actions(aoi)),
      el("div", {}, mapNode, el("p", { class: "map-note" }, "Click the map, then scroll to zoom.")),
      el("div", { class: "facts" },
        fact(fmt.area(aoi.area_sqkm), "area"),
        fact(aoi.n_parts, aoi.n_parts === 1 ? "polygon" : "polygons"),
        fact(aoi.n_vertices.toLocaleString(), "vertices"),
        fact(fmt.day(aoi.created_at), "registered")),
      aoi.visibility === "public"
        ? el("p", { class: "small muted" }, "Public link: ", el("a", { href: shareLink }, shareLink)) : null);

    show(layout(el("div", { class: "stack" }, header, runNode, placeCard(aoi), filesNode, apiCard(aoi, layers))));
    mountAoiMap(mapNode, aoi.geometry);

    if (ACTIVE.has(aoi.status)) {
      let seen = JSON.stringify([status, layers]);
      state.pollTimer = setInterval(async () => {
        if (location.hash !== `#/aoi/${uid}`) return;
        let fresh, freshLayers;
        try {
          [fresh, freshLayers] = await Promise.all([api(`/aois/${uid}/status/`), api(`/aois/${uid}/layers/`)]);
        } catch (_) { return; }
        if (!ACTIVE.has(fresh.status)) {
          await loadAois().catch(() => null);
          route();
          return;
        }
        const now = JSON.stringify([fresh, freshLayers]);
        if (now === seen) {
          // Nothing changed: only the running steps' clocks move.
          for (const cell of runNode.querySelectorAll("[data-start]")) cell.textContent = fmt.took(cell.dataset.start);
          return;
        }
        seen = now;
        const nextChip = chip(fresh.status);
        statusChip.replaceWith(nextChip);
        statusChip = nextChip;
        const nextRun = runCard(fresh, catalog);
        runNode.replaceWith(nextRun);
        runNode = nextRun;
        const nextFiles = filesCard(freshLayers, catalog);
        filesNode.replaceWith(nextFiles);
        filesNode = nextFiles;
      }, 4000);
    }
  }

  function apiCard(aoi, layers) {
    const base = `${location.origin}${API}/aois/${aoi.uid}`;
    const lines = [
      `# This AOI's values (data=, fields=, years=, compact= as in get_tehsil_data)`,
      `curl -H "X-API-Key: $AOI_KEY" "${base}/data/?data=lulc_vector,terrain&compact=true"`,
      ``,
      `# Files of this AOI, each with its download_url`,
      `curl -H "X-API-Key: $AOI_KEY" ${base}/layers/`,
      ``,
      `# Everything as one zip`,
      `curl -H "X-API-Key: $AOI_KEY" -o ${aoi.uid}.zip ${base}/download/`,
    ];
    if (layers.excel_url) lines.push("", "# The Excel summary", `curl -H "X-API-Key: $AOI_KEY" -o ${aoi.uid}.xlsx ${layers.excel_url}`);
    const text = lines.join("\n");
    const snippet = el("pre", { class: "snippet" }, text);
    return el("section", { class: "card stack" },
      el("div", { class: "row spread" }, el("h3", {}, "From a script"), copyButton(text, { label: "Copy commands", target: snippet })),
      el("p", { class: "muted small" },
        "Every Download link above is a plain URL: it works in this browser while you are signed in",
        aoi.visibility === "public" ? ", and for anyone, since this AOI is public" : "",
        ". Scripts send an API key (", el("a", { href: "#/keys" }, "API keys"), ") in the X-API-Key header. All calls and their parameters are in the ",
        el("a", { href: "#/api" }, "API guide"), "."),
      snippet);
  }

  // --- API keys ----------------------------------------------------------------------------
  async function showKeys() {
    const errorBox = el("div");
    const newKeyBox = el("div");
    const table = el("tbody");
    const name = el("input", { type: "text", name: "name", maxlength: "100", required: true, placeholder: "e.g. field-laptop" });
    const expiry = el("select", { name: "expires_in_days" },
      el("option", { value: "30" }, "30 days"),
      el("option", { value: "90" }, "90 days"),
      el("option", { value: "365", selected: true }, "1 year"));

    const refresh = async () => {
      const keys = await api("/keys/");
      table.replaceChildren(...keys.map((key) => {
        const revoke = el("button", { type: "button", class: "danger" }, "Revoke");
        revoke.addEventListener("click", async () => {
          if (!window.confirm(`Revoke “${key.name}”? Scripts using it will stop working.`)) return;
          try { await api(`/keys/${encodeURIComponent(key.prefix)}/`, { method: "DELETE" }); await refresh(); } catch (err) { window.alert(err.message); }
        });
        return el("tr", {},
          el("td", {}, key.name), el("td", {}, el("code", {}, `${key.prefix}…`)),
          el("td", {}, fmt.day(key.created_at)), el("td", {}, fmt.day(key.expires_at)),
          el("td", {}, key.last_used_at ? fmt.when(key.last_used_at) : "never"), el("td", {}, revoke));
      }));
      if (!keys.length) table.append(el("tr", {}, el("td", { colspan: "6", class: "muted" }, "No keys yet.")));
    };

    const form = el("form", { class: "row" },
      el("div", { style: "flex: 1; min-width: 200px" }, el("label", {}, "Name"), name),
      el("div", {}, el("label", {}, "Expires after"), expiry),
      el("div", { style: "align-self: flex-end" }, el("button", { class: "primary", type: "submit" }, "Create key")));
    form.addEventListener("submit", async (event) => {
      event.preventDefault();
      errorBox.replaceChildren();
      newKeyBox.replaceChildren();
      try {
        const created = await api("/keys/", { method: "POST", body: { name: name.value, expires_in_days: Number(expiry.value) } });
        const keyNode = el("span", { class: "key" }, created.key);
        newKeyBox.append(alertBox("warn", "Copy this key now. It is shown only once; CoRE Stack stores only its hash."),
          el("div", { class: "keybox" }, keyNode, copyButton(created.key, { target: keyNode, small: false })));
        name.value = "";
        await refresh();
      } catch (err) {
        errorBox.append(alertBox("error", err.message));
      }
    });

    show(el("section", { class: "card stack" },
      el("h1", {}, "API keys"),
      el("p", { class: "muted" }, "A key lets a script call the AOI API as you, with the X-API-Key header. ",
        el("a", { href: "#/api" }, "See the API guide.")),
      form, errorBox, newKeyBox,
      el("table", {},
        el("thead", {}, el("tr", {}, ["Name", "Key", "Created", "Expires", "Last used", ""].map((h) => el("th", {}, h)))),
        table)));
    try { await refresh(); } catch (err) { errorBox.append(alertBox("error", err.message)); }
  }

  // --- API guide ---------------------------------------------------------------------------
  // The text is in api-guide.json. In it `x` is code, [text](link) a link, and
  // {base} and the limits' names in braces stand for this server's values.
  const ACCESS = { key: "Needs an API key", public: "Public AOIs: no key. Private AOIs: needs a key", open: "No key needed" };

  function loadGuide() {
    if (!state.guidePromise) {
      const known = { base: `${location.origin}${API}` };
      for (const [key, value] of Object.entries(CONFIG.limits)) known[key] = value.toLocaleString();
      const fill = (text) => text.replace(/\{(\w+)\}/g, (all, key) => (key in known ? known[key] : all));
      state.guidePromise = fetch(CONFIG.guide_url).then((response) => {
        if (!response.ok) throw new Error(`The guide could not be loaded (${response.status})`);
        return response.text();
      }).then((text) => JSON.parse(text, (_, value) => (typeof value === "string" ? fill(value) : value)))
        .catch((err) => { state.guidePromise = null; throw err; });
    }
    return state.guidePromise;
  }

  function guideLink(id, text) {
    const hash = id ? `#/api/${id}` : "#/api";
    // The address does not change on a second click, so scroll here too.
    return el("a", { href: hash, onclick: () => { if (location.hash === hash) scrollToGuide(id); } }, text);
  }

  function rich(text) {
    return text.split(/(`[^`]+`|\[[^\]]+\]\([^)]+\))/).map((part) => {
      if (part.startsWith("`") && part.length > 1) return el("code", {}, part.slice(1, -1));
      const link = part.match(/^\[([^\]]+)\]\(#\/api\/?([^)]*)\)$/);
      return link ? guideLink(link[2], link[1]) : part;
    });
  }

  function codeBlock(lines, label) {
    const text = lines.join("\n");
    const node = el("pre", { class: "snippet" }, text);
    return el("div", { class: "code" },
      el("div", { class: "row spread" }, el("span", { class: "muted small" }, label), copyButton(text, { target: node })), node);
  }

  function guideTable(headers, rows) {
    return el("div", { class: "scroll-x" }, el("table", {},
      el("thead", {}, el("tr", {}, headers.map((h) => el("th", {}, h)))),
      el("tbody", {}, rows.map((cells) => el("tr", {}, cells.map((cell) => el("td", {}, cell)))))));
  }

  const methodBadge = (method) => el("span", { class: `method ${method.toLowerCase()}` }, method);

  function guideCard(id, title, ...content) {
    return el("section", { class: "card stack guide-card", id: `guide-${id}` },
      el("div", { class: "row spread" }, el("h2", {}, title), el("span", { class: "small" }, guideLink("", "Back to the list"))),
      content);
  }

  function endpointCard(e) {
    const need = (p) => (p.required ? el("span", { class: "chip required" }, p.required === true ? "required" : p.required) : "optional");
    return guideCard(e.id, e.title,
      el("p", { class: "endpoint" }, methodBadge(e.method), " ", el("code", {}, `${API}${e.path}`)),
      el("p", { class: "muted small" }, ACCESS[e.access]),
      e.about.map((text) => el("p", {}, rich(text))),
      el("h3", {}, "Parameters"),
      e.params.length ? guideTable(["Name", "Where", "Type", "Required", "If left out", "Details"], e.params.map((p) => [
        el("code", {}, p.name), p.in, p.type, need(p), p.default ? rich(p.default) : "—",
        [rich(p.details), p.values ? el("div", { class: "small" }, "Values: ", p.values.map((v, i) => [i ? ", " : "", el("code", {}, v)])) : null],
      ])) : el("p", {}, "None."),
      el("h3", {}, "How to call it"),
      e.examples.map((x) => codeBlock(x.lines, x.label)),
      el("h3", {}, `Answer (${e.success})`),
      e.response ? codeBlock(e.response, "JSON") : null,
      e.answer ? el("p", {}, rich(e.answer)) : null,
      e.fields && e.fields.length ? guideTable(["In the answer", "Meaning"], e.fields.map((f) => [el("code", {}, f.name), rich(f.details)])) : null,
      e.errors.length ? [el("h3", {}, "Errors"), guideTable(["Status", "When"], e.errors.map((x) => [String(x.status), rich(x.when)]))] : null);
  }

  function startCard() {
    const base = `${location.origin}${API}`;
    return guideCard("start", "Before you start",
      el("ol", {},
        el("li", {}, "Sign in and create a key on the ", el("a", { href: "#/keys" }, "API keys"), " page. It is shown once, so copy it. Keep it secret: a key can do what you can do."),
        el("li", {}, "Send it with every call in the ", el("code", {}, "X-API-Key"), " header. The examples read it from ", el("code", {}, "AOI_KEY"), ":")),
      codeBlock(["export AOI_KEY=your_key", `curl -H "X-API-Key: $AOI_KEY" ${base}/auth/me/`], "Set the key and check it"),
      el("ul", {},
        el("li", {}, "Addresses end with a slash. Keep it: without it the call may not go through."),
        el("li", {}, "In the examples, replace ", el("code", {}, "AOI_UID"), " with the AOI's uid. It is in the answer when you register, and under the AOI's name on this site."),
        el("li", {}, "Call the API from a script or a server. Browsers block calls from pages of other websites."),
        location.protocol === "https:" ? el("li", {}, "If the call fails with a certificate error, see ", guideLink("certificate", "Certificate errors"), ".") : null));
  }

  function errorsCard() {
    return guideCard("errors", "Answers and errors",
      el("p", {}, "Every answer except a file is JSON with three parts. ", el("code", {}, "status"), " is ", el("code", {}, "success"), " or ", el("code", {}, "error"),
        ", ", el("code", {}, "error_message"), " says what is wrong, and ", el("code", {}, "data"), " holds the result."),
      codeBlock(["{\"status\": \"error\", \"error_message\": \"Unknown or unsupported datasets: lulc\", \"data\": null}"], "An error"),
      guideTable(["Status", "Meaning"], [
        ["200, 201, 202", "Done; created; accepted and still computing."],
        ["400", "A parameter is wrong. The message says which."],
        ["401", "The key is missing, wrong, revoked or expired."],
        ["403", "You may not do this, e.g. change another user's public AOI."],
        ["404", "It does not exist, or it is private and not yours."],
        ["409", "Not possible right now, e.g. the AOI is still computing."],
        ["429", ["You reached a ", guideLink("limits", "limit"), "."]],
      ]));
  }

  function limitsCard() {
    const l = Object.fromEntries(Object.entries(CONFIG.limits).map(([k, v]) => [k, v.toLocaleString()]));
    return guideCard("limits", "Limits", guideTable(["What", "Limit"], [
      ["Area of an AOI", `${l.min_area_ha} ha to ${l.max_area_sqkm} km², in India`],
      ["Width and height of an AOI", `${l.max_bbox_deg}° each`],
      ["Boundary", `${l.max_parts} polygons and ${l.max_vertices} points`],
      ["File", `${l.max_upload_mb} MB`],
      ["New AOIs", `${l.daily_quota} in 24 hours, deleted ones included`],
      ["AOIs computing at once", `${l.active_quota} for each user`],
      ["Calls to register an AOI", `${l.register_rate}, failed ones included`],
      ["API keys", `${l.max_keys} for each user`],
      ["Reading and downloading", "No limit"],
    ]));
  }

  function datasetsCard(guide, catalog) {
    const search = el("input", { type: "search", placeholder: "Find a dataset or field", "aria-label": "Find a dataset or field" });
    const rows = Object.entries(guide.datasets).map(([id, d]) => {
      const live = catalog && catalog.layers[id];
      const years = live && live.years && live.years.length ? `${live.years[0]}–${live.years[live.years.length - 1]}` : "—";
      const node = el("tr", {},
        el("td", {}, el("code", {}, id)),
        el("td", {}, d.title, live && live.available === false ? el("div", { class: "muted small" }, "Not on this server") : null,
          guide.dataset_notes[id] ? el("div", { class: "muted small" }, rich(guide.dataset_notes[id])) : null),
        el("td", {}, years),
        el("td", {}, d.fields.length
          ? el("details", {}, el("summary", {}, `${d.fields.length} field${d.fields.length > 1 ? "s" : ""}`),
            el("ul", { class: "fields" }, d.fields.map(([name, unit]) => el("li", {}, el("code", {}, name), unit ? ` ${unit}` : ""))))
          : el("span", { class: "muted small" }, "Files only")));
      return { node, text: [id, d.title, ...d.fields.map((f) => f[0])].join(" ").toLowerCase() };
    });
    search.addEventListener("input", () => {
      const text = search.value.trim().toLowerCase();
      for (const row of rows) row.node.hidden = !row.text.includes(text);
    });
    return guideCard("datasets", "Datasets and their fields",
      el("p", {}, "The ids to use in ", el("code", {}, "datasets"), " and ", el("code", {}, "data"), ", and the fields to use in ", el("code", {}, "fields"),
        ", with their units. Years are for ", el("code", {}, "start_year"), ", ", el("code", {}, "end_year"), " and ", el("code", {}, "years"), "."),
      search,
      el("div", { class: "scroll-x" }, el("table", {},
        el("thead", {}, el("tr", {}, ["Dataset id", "What it is", "Years", "Fields in /data/"].map((h) => el("th", {}, h)))),
        el("tbody", {}, rows.map((row) => row.node)))));
  }

  // The CSE web server leaves its intermediate certificate out. Remove this card once it sends it.
  function certificateCard() {
    return guideCard("certificate", "Certificate errors",
      el("p", {}, "This server leaves out part of its security certificate. Browsers find that part themselves, but curl may stop with ",
        el("code", {}, "unable to get local issuer certificate"), " and Python with ", el("code", {}, "SSLError"),
        ". Get the missing part once from Let's Encrypt, which issued it:"),
      codeBlock(["for c in int-yr1 int-yr2 int-yr3 root-yr; do", "  curl -s https://letsencrypt.org/certs/gen-y/$c.pem", "done > aoi-ca.pem"], "Get the certificates"),
      el("p", {}, "Then add ", el("code", {}, "--cacert aoi-ca.pem"), " to curl, or ", el("code", {}, "session.verify = \"aoi-ca.pem\""),
        " to the Python script. Do not turn the check off: others could then read your key."));
  }

  function scrollToGuide(id) {
    const node = id && document.getElementById(`guide-${id}`);
    if (node) node.scrollIntoView();
    else window.scrollTo(0, 0);
  }

  async function showApiGuide(id) {
    if (document.getElementById("guide")) { scrollToGuide(id); return; }
    show(el("section", { class: "card" }, el("p", { class: "muted" }, "Loading…")));
    let guide, catalog;
    try {
      [guide, catalog] = await Promise.all([loadGuide(), datasets().catch(() => null)]);
    } catch (err) {
      show(el("section", { class: "card" }, alertBox("error", err.message)));
      return;
    }
    if (!location.hash.startsWith("#/api")) return; // left while it loaded
    const secure = location.protocol === "https:";
    const base = `${location.origin}${API}`;
    const more = [["start", "Before you start"], ["script", "A full example in Python"], ["datasets", "Datasets and their fields"],
      ["errors", "Answers and errors"], ["limits", "Limits"], secure ? ["certificate", "Certificate errors"] : null].filter(Boolean);
    show(el("div", { id: "guide" },
      el("section", { class: "card stack" },
        el("h1", {}, "API guide"),
        el("p", {}, "Register an AOI, follow its computation and get its data from a script. Every address below starts with ", el("code", {}, base), "."),
        guide.groups.map((group) => [
          el("h3", {}, group.title),
          group.note ? el("p", { class: "muted small" }, group.note) : null,
          el("div", { class: "scroll-x" }, el("table", { class: "calls" }, el("tbody", {}, group.endpoints.map((e) => el("tr", {},
            el("td", {}, methodBadge(e.method)), el("td", {}, el("code", {}, e.path)), el("td", {}, guideLink(e.id, e.title))))))),
        ]),
        el("h3", {}, "Also in this guide"),
        el("p", {}, more.map(([key, title], i) => [i ? " · " : "", guideLink(key, title)]))),
      startCard(),
      guide.groups.flatMap((group) => group.endpoints.map(endpointCard)),
      guideCard("script", "A full example in Python",
        el("p", {}, "Registers a boundary, waits, prints the yearly water balance and saves the Excel summary. It needs ", el("code", {}, "pip install requests"), "."),
        codeBlock(guide.script, "Python 3.8 or newer")),
      datasetsCard(guide, catalog), errorsCard(), limitsCard(), secure ? certificateCard() : null));
    scrollToGuide(id);
  }

  // --- Start ---------------------------------------------------------------------------------
  async function boot() {
    try {
      const me = await api("/auth/me/");
      state.me = me.authenticated ? me.user : null;
      if (state.me) await Promise.all([loadProjects(), loadAois()]);
    } catch (_) {
      state.me = null;
    }
    renderAccount();
    window.addEventListener("hashchange", route);
    route();
  }

  boot();
})();
