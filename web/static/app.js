"use strict";

const paths = {
  grid: '<rect x="3" y="3" width="7" height="7" rx="1.5"/><rect x="14" y="3" width="7" height="7" rx="1.5"/><rect x="3" y="14" width="7" height="7" rx="1.5"/><rect x="14" y="14" width="7" height="7" rx="1.5"/>',
  ticket: '<path d="M4 5h16a1 1 0 0 1 1 1v3a3 3 0 0 0 0 6v3a1 1 0 0 1-1 1H4a1 1 0 0 1-1-1v-3a3 3 0 0 0 0-6V6a1 1 0 0 1 1-1Z"/><path d="M15 5v3m0 3v2m0 3v3"/>',
  film: '<rect x="3" y="3" width="18" height="18" rx="2"/><path d="M7 3v18M17 3v18M3 8h4m-4 8h4m10-8h4m-4 8h4"/>',
  scan: '<path d="M8 3H5a2 2 0 0 0-2 2v3m13-5h3a2 2 0 0 1 2 2v3M3 16v3a2 2 0 0 0 2 2h3m8 0h3a2 2 0 0 0 2-2v-3M3 12h18m-13 4 3 3 5-5"/>',
  chart: '<path d="M3 3v16a2 2 0 0 0 2 2h16M7 15l4-5 4 2 6-8"/>',
  plus: '<path d="M12 5v14M5 12h14"/>',
  chevron: '<path d="m7 10 5 5 5-5"/>',
  calendar: '<rect x="3" y="5" width="18" height="16" rx="2"/><path d="M16 3v4M8 3v4M3 11h18m-14 4h2m3 0h2"/>',
  pin: '<path d="M20 10c0 6-8 11-8 11S4 16 4 10a8 8 0 1 1 16 0Z"/><circle cx="12" cy="10" r="2.5"/>',
  refresh: '<path d="M20 7v5h-5M4 17v-5h5"/><path d="M6 7a7 7 0 0 1 11-2l3 4M4 15l3 4a7 7 0 0 0 11-2"/>',
  download: '<path d="M12 3v12m-5-5 5 5 5-5M4 15v5a1 1 0 0 0 1 1h14a1 1 0 0 0 1-1v-5"/>',
  spark: '<path d="m12 3 2.5 6.5L21 12l-6.5 2.5L12 21l-2.5-6.5L3 12l6.5-2.5L12 3Zm7-1v4m-2-2h4"/>',
  monitor: '<rect x="3" y="3" width="18" height="13" rx="2"/><path d="M8 21h8m-4-5v5"/>',
  wallet: '<path d="M20 8V5a1 1 0 0 0-1-1H5a2 2 0 0 0 0 4h15v12H5a2 2 0 0 1-2-2V6m17 6h-5v4h5"/>',
  people: '<circle cx="9" cy="7" r="3"/><path d="M3 21v-3a6 6 0 0 1 12 0v3m2-17a3 3 0 0 1 0 6m3 11v-3a6 6 0 0 0-3-5"/>',
  check: '<path d="m5 12 4 4L19 6"/>',
  close: '<path d="m6 6 12 12M6 18 18 6"/>',
  search: '<circle cx="10.5" cy="10.5" r="6.5"/><path d="m16 16 5 5"/>',
  eye: '<path d="M2 12s3.5-7 10-7 10 7 10 7-3.5 7-10 7S2 12 2 12Z"/><circle cx="12" cy="12" r="3"/>',
  info: '<circle cx="12" cy="12" r="9"/><path d="M12 11v6m0-10h.01"/>',
  print: '<path d="M6 9V3h12v6M6 18H4a1 1 0 0 1-1-1v-6a2 2 0 0 1 2-2h14a2 2 0 0 1 2 2v6a1 1 0 0 1-1 1h-2"/><path d="M6 14h12v7H6zm11-2h.01"/>',
};
const icon = name => `<svg class="icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${paths[name] || paths.film}</svg>`;
const $ = selector => document.querySelector(selector);
const esc = value => String(value ?? "").replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const num = value => new Intl.NumberFormat("en-US").format(Number(value || 0));
const money = value => `${num(Math.round(Number(value || 0)))} ₫`;
const shortMoney = value => {
  const n = Number(value || 0);
  return n >= 1e6 ? `${(n / 1e6).toFixed(2).replace(/0$/, "")}M ₫` : `${num(n)} ₫`;
};
const dateTime = value => {
  const d = new Date(value);
  return Number.isNaN(d.getTime()) ? "Unknown date" : d.toLocaleString("en-GB", {day:"2-digit", month:"short", hour:"2-digit", minute:"2-digit"});
};
const theme = id => ({"MOV_ODYSSEY_2026":"odyssey", "MOV_SMBND_2026":"spider", "MOV_VN2_2026":"predator"}[String(id)] || "odyssey");
const posterTitle = movie => esc(movie.title);
const movieStatus = movie => ({NOW_SHOWING:"Now showing", COMING_SOON:"Coming soon", ENDED:"Ended"}[movie.status] || "Unavailable");
const titles = {
  overview: ["THE BIG PICTURE", "Your cinema, at a glance.", "Good stories. Full seats. Everything in one place.", "Overview"],
  bookings: ["THE BOX OFFICE", "Make room for a good story.", "Find, create, and manage your cinema bookings.", "Bookings"],
  movies: ["ON THE BIG SCREEN", "A world of stories.", "Explore your movie library and book the next adventure.", "Movie library"],
  attendance: ["A WARM WELCOME", "They’re here for the story.", "Find a booking and check your guests in with a click.", "Attendance"],
  reports: ["BEHIND THE NUMBERS", "See the bigger picture.", "Explore ticket activity, revenue, and audience trends.", "Reports"],
};
let data = null;
let view = "overview";
let search = "";
let statusFilter = "all";
let page = 1;
let requestSequence = 0;
let busy = false;
let pendingCancel = null;
let toastTimer;
let searchTimer;
let seatPlan = null;
let selectedSeats = new Set();
let seatRequest = 0;
const seatLabel = seat => `${seat.row_label}${seat.seat_number}`;
const seatType = seat => ({STANDARD:"Standard", VIP:"VIP", COUPLE:"Couple"}[seat.seat_type] || "Seat");
function screeningLabel(show) {
  const day = new Date(String(show.show_date).slice(0,10) + "T12:00:00");
  return `${day.toLocaleDateString("en-GB",{day:"numeric",month:"short",year:"numeric"})} · ${String(show.start_time).slice(0,5)} · ${show.auditorium} · ${show.screen_format}`;
}

function hydrateIcons(root = document) {
  root.querySelectorAll("[data-icon]").forEach(el => { el.innerHTML = icon(el.dataset.icon); });
}

function toast(message, error = false) {
  const el = $("#toast");
  clearTimeout(toastTimer);
  el.textContent = message;
  el.classList.toggle("error", error);
  el.hidden = false;
  toastTimer = setTimeout(() => { el.hidden = true; }, 5000);
}

async function api(path, body) {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 15000);
  try {
    const response = await fetch(path, {signal: controller.signal, ...(body !== undefined ? {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify(body)} : {})});
    const result = await response.json();
    if (!response.ok) {
      const error = new Error(result.error || "The request could not be completed.");
      error.status = response.status;
      throw error;
    }
    return result;
  } catch (error) {
    if (error.name === "AbortError") throw new Error("The connection timed out. Please try again.");
    if (error instanceof TypeError) throw new Error("Cannot reach the local server. Check that it is running.");
    throw error;
  } finally { clearTimeout(timeout); }
}

function query() {
  return new URLSearchParams({period: $("#period").value, city: $("#city").value}).toString();
}

async function load(manual = false) {
  const sequence = ++requestSequence;
  $("#refresh").disabled = true;
  try {
    const result = await api(`/api/state?${query()}`);
    if (sequence !== requestSequence) return;
    data = result;
    $("#connection-error").hidden = true;
    $("#content").setAttribute("aria-busy", "false");
    $("#source-pill").innerHTML = "<i></i>MySQL connected";
    $("#source-pill").title = "Using the MySQL movies, booking_analytics, and attendance tables.";
    $("#nav-count").textContent = num(data.stats.bookings);
    $("#sync-label").textContent = `Updated ${new Date().toLocaleTimeString([], {hour:"2-digit", minute:"2-digit"})}`;
    $("#footer-source").textContent = "Cinema data · MySQL";
    const city = $("#city").value;
    $("#city").innerHTML = `<option value="">All cities</option>${data.city_options.map(c => `<option value="${esc(c)}">${esc(c)}</option>`).join("")}`;
    $("#city").value = city;
    render();
    if (manual) toast("Your workspace is up to date.");
  } catch (error) {
    if (sequence !== requestSequence) return;
    $("#connection-error").textContent = `${error.message}${data ? " Displaying the last successfully loaded data." : " Use the refresh button to retry."}`;
    $("#connection-error").hidden = false;
    $("#source-pill").innerHTML = "Connection unavailable";
    $("#content").setAttribute("aria-busy", "false");
    if (!data) $("#content").innerHTML = empty("Your workspace is waiting", "Start the local server, then refresh to connect.", "monitor");
  } finally {
    if (sequence === requestSequence) $("#refresh").disabled = false;
  }
}

function empty(title, text, symbol = "film") {
  return `<div class="empty"><span>${icon(symbol)}</span><h3>${esc(title)}</h3><p>${esc(text)}</p></div>`;
}

function metrics() {
  const s = data.stats;
  const rate = s.tickets ? Math.round(Number(s.checked_in) / Number(s.tickets) * 100) : 0;
  const cards = [
    ["Tickets sold", num(s.tickets), "ticket", "Confirmed tickets", "in selected period"],
    ["Booking revenue", shortMoney(s.revenue), "wallet", "Confirmed bookings", "cancellations excluded"],
    ["Total bookings", num(s.bookings), "film", `${num(s.cancelled)} cancelled`, "in selected period"],
    ["Guests checked in", num(s.checked_in), "people", `${rate}% arrival rate`, `${num(Number(s.tickets) - Number(s.checked_in))} guests expected`],
  ];
  return `<section class="metrics" aria-label="Cinema statistics">${cards.map(([label, value, symbol, highlight, caption], i) => `<article class="metric"><div class="metric-top"><span class="metric-label">${label}</span><span class="metric-icon">${icon(symbol)}</span></div><div class="metric-value ${i === 1 ? "money" : ""}" ${i === 1 ? `title="${esc(money(s.revenue))}"` : ""}>${value}</div><div class="metric-foot"><strong>${highlight}</strong><span>· ${caption}</span></div></article>`).join("")}</section>`;
}

function activityChart(revenue = false) {
  const today = $("#period").value === "today";
  const source = today && !revenue ? data.hourly : data.daily;
  let points;
  if (today && !revenue) {
    const map = new Map(source.map(r => [Number(r.hour), Number(r.tickets)]));
    const first = Math.min(9, ...map.keys()), last = Math.max(23, ...map.keys());
    points = Array.from({length:last - first + 1}, (_, i) => ({label:`${String(i + first).padStart(2,"0")}:00`, value:map.get(i + first) || 0}));
  } else {
    const map = new Map(source.map(r => [String(r.day).slice(0,10), Number(revenue ? r.revenue : r.tickets)]));
    let start = new Date();
    const period = $("#period").value;
    if (period === "all" && map.size) start = new Date([...map.keys()].sort()[0] + "T12:00:00");
    else start.setDate(start.getDate() - (period === "30d" ? 29 : period === "7d" ? 6 : 0));
    const end = new Date();
    if (period === "all" && map.size) {
      const last = new Date([...map.keys()].sort().at(-1) + "T12:00:00");
      if (last > end) end.setTime(last.getTime());
    }
    points = [];
    for (const d = new Date(start); d.setHours(12,0,0,0) <= new Date(end).setHours(12,0,0,0); d.setDate(d.getDate()+1)) {
      const key = `${d.getFullYear()}-${String(d.getMonth()+1).padStart(2,"0")}-${String(d.getDate()).padStart(2,"0")}`;
      points.push({label:d.toLocaleDateString("en-GB", {day:"numeric",month:"short"}), value:map.get(key) || 0});
      if (points.length > 3660) break;
    }
  }
  if (!points.length) return empty("No activity yet", "Your ticket activity will appear here as bookings arrive.");
  const width = 620, height = 225, left = revenue ? 60 : 38, right = 15, top = 15, bottom = 36;
  const max = Math.max(4, ...points.map(p => p.value));
  const ceiling = Math.ceil(max / 4) * 4;
  const x = i => left + (points.length === 1 ? (width-left-right)/2 : i / (points.length - 1) * (width-left-right));
  const y = value => height-bottom - value/ceiling * (height-bottom-top);
  const coords = points.map((p,i) => `${x(i).toFixed(1)},${y(p.value).toFixed(1)}`).join(" ");
  const yLabel = v => revenue ? shortMoney(v) : num(v);
  const grid = Array.from({length:5},(_,i) => {
    const value = ceiling*i/4, yy = y(value);
    return `<line x1="${left}" x2="${width-right}" y1="${yy}" y2="${yy}" stroke="#f0eef5" stroke-dasharray="3 5"/><text x="${left-11}" y="${yy+4}" text-anchor="end">${esc(yLabel(value))}</text>`;
  }).join("");
  const step = Math.max(1, Math.ceil(points.length / 7));
  const labels = points.map((p,i) => i % step === 0 || i === points.length-1 ? `<text x="${x(i)}" y="${height-9}" text-anchor="${i === points.length-1 ? "end" : i === 0 ? "start" : "middle"}">${esc(p.label)}</text>` : "").join("");
  return `<div class="chart"><svg viewBox="0 0 ${width} ${height}" role="img" aria-label="${revenue ? "Confirmed revenue" : "Confirmed tickets"} over the selected period. Total: ${esc(revenue ? money(data.stats.revenue) : num(data.stats.tickets))}"><defs><linearGradient id="chart-fill" x1="0" x2="0" y1="0" y2="1"><stop offset="0%" stop-color="#b4a0ef" stop-opacity=".3"/><stop offset="100%" stop-color="#b4a0ef" stop-opacity=".02"/></linearGradient></defs>${grid}<polygon points="${x(0)},${height-bottom} ${coords} ${x(points.length-1)},${height-bottom}" fill="url(#chart-fill)"/><polyline points="${coords}" fill="none" stroke="#a18ade" stroke-width="2.5" stroke-linejoin="round" stroke-linecap="round"/>${points.filter((_,i)=>points.length < 40 || i % step === 0).map(p => {const i=points.indexOf(p);return `<circle cx="${x(i)}" cy="${y(p.value)}" r="3.4" fill="#a18ade" stroke="white" stroke-width="2"><title>${esc(p.label)}: ${esc(revenue ? money(p.value) : num(p.value) + " tickets")}</title></circle>`;}).join("")}${labels}</svg></div>`;
}

function popularPanel() {
  return `<section class="panel"><div class="panel-header"><div><h2>Audience favourites</h2><p>The stories bringing people in</p></div><a class="text-button" href="#movies">View all</a></div><div class="popular-list">${data.popular.length ? data.popular.slice(0,4).map(row => `<div class="popular-item"><div class="mini-poster poster ${theme(row.movie_id)}" aria-hidden="true"></div><div class="popular-info"><strong title="${esc(row.movie_name)}">${esc(row.movie_name)}</strong><span>${money(row.revenue)} revenue</span></div><div class="popular-number">${num(row.tickets)}<small>tickets</small></div></div>`).join("") : empty("The spotlight is open", "Create a booking to see popular movies.")}</div></section>`;
}

function chartPanel(revenue = false) {
  return `<section class="panel"><div class="panel-header"><div><h2>${revenue ? "Revenue over time" : "Ticket activity"}</h2><p>${$("#period").value === "today" && !revenue ? "Confirmed tickets by booking hour" : "Confirmed " + (revenue ? "revenue" : "tickets") + " by booking date"}</p></div><span class="chart-legend"><i></i>${revenue ? "Revenue" : "Tickets"}</span></div>${activityChart(revenue)}<div class="chart-summary">${icon("info")}Based on booking time, not screening time.</div></section>`;
}

function statusBadge(row, attendance = false) {
  if (row.booking_status === "CANCELLED") return '<span class="badge cancelled">Cancelled</span>';
  if (row.checked_in_at) return '<span class="badge checked">Checked in</span>';
  return attendance ? '<span class="badge pending">Expected</span>' : '<span class="badge">Confirmed</span>';
}

function tableHTML(rows, isAttendance = false, compact = false) {
  if (!rows.length) return empty(search ? "No matching bookings" : "No bookings in this view", search ? "Try another movie, booking ID, cinema, or city." : "Choose a different date range or create a new booking.", "ticket");
  return `<div class="table-scroll"><table><thead><tr><th scope="col">Booking ID</th><th scope="col">Movie</th><th scope="col">Cinema / City</th><th scope="col">Tickets</th><th scope="col">${isAttendance ? "Check-in" : "Amount"}</th><th scope="col">Status</th>${compact ? "" : '<th scope="col">Actions</th>'}</tr></thead><tbody>${rows.map(row => `<tr><td><button class="booking-link" data-detail="${esc(row.booking_id)}">${esc(row.booking_id)}</button><span class="table-subtitle">${esc(dateTime(row.booking_time))}</span></td><td><span class="table-title" title="${esc(row.movie_name)}">${esc(row.movie_name)}</span><span class="table-subtitle">${row.seats?.length ? esc(row.seats.map(seatLabel).join(", ")) : esc(row.movie_id)}</span></td><td><span class="table-title">${esc(row.theater)}</span><span class="table-subtitle">${esc(row.city)}</span></td><td>${num(row.tickets)}</td><td>${isAttendance ? (row.checked_in_at ? esc(dateTime(row.checked_in_at)) : "—") : money(row.total_amount)}</td><td>${statusBadge(row, isAttendance)}</td>${compact ? "" : `<td><div class="actions">${row.booking_status === "CONFIRMED" && !row.checked_in_at ? `<button class="button soft" data-checkin="${esc(row.booking_id)}">Check in</button>` : ""}<button class="icon-button" data-detail="${esc(row.booking_id)}" aria-label="View booking ${esc(row.booking_id)}">${icon("eye")}</button>${row.booking_status === "CONFIRMED" && !row.checked_in_at ? `<button class="icon-button" data-cancel="${esc(row.booking_id)}" aria-label="Cancel booking ${esc(row.booking_id)}">${icon("close")}</button>` : ""}</div></td>`}</tr>`).join("")}</tbody></table></div>`;
}

function filteredRows() {
  const term = search.toLocaleLowerCase();
  return data.bookings.filter(row => {
    if (view === "attendance" && row.booking_status === "CANCELLED") return false;
    const status = row.booking_status === "CANCELLED" ? "cancelled" : row.checked_in_at ? "checked" : "confirmed";
    return (statusFilter === "all" || statusFilter === status) && (!term || [row.booking_id,row.movie_name,row.city,row.theater].some(v => String(v).toLocaleLowerCase().includes(term)));
  });
}

function updateTable() {
  if (!$("#table-area")) return;
  const rows = filteredRows(), size = 10, pages = Math.max(1, Math.ceil(rows.length / size));
  page = Math.min(page, pages);
  $("#table-area").innerHTML = tableHTML(rows.slice((page-1)*size,page*size), view === "attendance") + `<div class="table-footer"><span>${rows.length ? `${num((page-1)*size+1)}–${num(Math.min(page*size,rows.length))} of ${num(rows.length)} bookings` : "0 bookings"}${Number(data.stats.bookings) > data.recent_limit ? ` · Searching the latest ${data.recent_limit}; export CSV for the full period` : ""}</span><div class="pagination"><button data-page="${page-1}" ${page<=1 ? "disabled" : ""}>Previous</button><span>${page} / ${pages}</span><button data-page="${page+1}" ${page>=pages ? "disabled" : ""}>Next</button></div></div>`;
}

function bookingPanel(isAttendance = false) {
  const tabs = isAttendance ? [["all","All guests"],["confirmed","Expected"],["checked","Checked in"]] : [["all","All bookings"],["confirmed","Confirmed"],["checked","Checked in"],["cancelled","Cancelled"]];
  return `<section class="panel table-panel"><div class="toolbar"><label class="search">${icon("search")}<input id="booking-search" aria-label="Search bookings" placeholder="Search movie, booking ID, cinema…" value="${esc(search)}"></label><div class="tabs" aria-label="Filter booking status">${tabs.map(([key,label])=>`<button data-status="${key}" class="${statusFilter===key ? "active" : ""}" aria-pressed="${statusFilter===key}">${label}</button>`).join("")}</div></div><div id="table-area"></div></section>`;
}

function overview() {
  return `<section class="hero" aria-label="Welcome to Frame"><div class="hero-copy"><div class="hero-label">${icon("spark")}LIGHTS. CAMERA. ALL UNDER CONTROL.</div><h2>A great day for<br>the big screen.</h2><p>From the first ticket to the final check-in,<br>keep every part of the experience in frame.</p></div><img src="/art.svg" alt="Illustrated cinema posters and a ticket"></section>${metrics()}<div class="dashboard-grid">${chartPanel()}${popularPanel()}</div><section class="panel table-panel"><div class="panel-header"><div><h2>Recent bookings</h2><p>A little box office activity</p></div><a href="#bookings" class="text-button">View all bookings</a></div>${tableHTML(data.bookings.slice(0,5),false,true)}<div class="table-footer"><span>Showing ${Math.min(5,data.bookings.length)} of ${num(data.stats.bookings)} bookings in this period</span><span>All times are local</span></div></section>`;
}

function movieCards() {
  const movies = data.movies.filter(m=>String(m.title).toLocaleLowerCase().includes(search.toLocaleLowerCase()));
  $("#movie-cards").innerHTML = movies.length ? movies.map(movie => `<article class="movie-card"><div class="poster ${theme(movie.movie_id)}" aria-hidden="true"><span class="poster-title">${posterTitle(movie)}</span><span class="poster-caption">${esc(movieStatus(movie))}</span></div><div class="movie-body"><h2>${esc(movie.title)}</h2><div class="movie-meta"><span>${esc(String(movie.language || "—").toUpperCase())} · ${movie.release_date ? esc(String(movie.release_date).slice(0,4)) : "Year unknown"}</span><span class="movie-rating">★ ${movie.rating == null ? "Unrated" : Number(movie.rating).toFixed(1) + " / 10"}</span></div><p class="movie-description">${esc(movie.overview || "Discover this story on the big screen.")}</p><button class="button soft" data-book-movie="${esc(movie.movie_id)}" ${movie.status === "NOW_SHOWING" ? "" : "disabled"}>${movie.status === "NOW_SHOWING" ? "Book tickets" : esc(movieStatus(movie))}</button></div></article>`).join("") : empty("No movies found", "Try a different movie title.");
}

function movies() {
  return `<section class="panel"><div class="toolbar"><label class="search">${icon("search")}<input id="movie-search" aria-label="Search movies" placeholder="Find your next story…" value="${esc(search)}"></label><span class="subtle-chip">${num(data.movies.length)} movies in library</span></div></section><div class="movies-grid" id="movie-cards"></div><p class="library-note">${icon("info")}Movie library is independent of the date and city filters. Artwork is illustrative.</p>`;
}

function attendance() {
  return `<section class="attendance-hero"><div><div class="eyebrow">READY WHEN THEY ARE</div><h2>Welcome your next guests.</h2><p>Enter a booking ID to find their ticket. Check-in applies to every ticket in the booking.</p><div class="attendance-highlight"><strong>${num(data.stats.checked_in)}</strong><span>of ${num(data.stats.tickets)} guests checked in<br>for the selected period</span></div></div><form id="lookup-form" class="checkin-form"><label class="sr-only" for="lookup-id">Booking ID</label><input id="lookup-id" placeholder="Enter a booking ID" required autocomplete="off" maxlength="50"><button type="submit" class="button primary">Find booking</button></form></section>${bookingPanel(true)}`;
}

function reports() {
  const total = data.cities.reduce((a,r)=>a+Number(r.tickets),0);
  return `${metrics()}<div class="report-grid">${chartPanel(true)}<section class="panel"><div class="panel-header"><div><h2>Where stories connect</h2><p>Confirmed tickets by city</p></div>${icon("pin")}</div><div class="city-list">${data.cities.length ? data.cities.map(row=>`<div class="city-row"><div><span>${esc(row.city)}</span><strong>${num(row.tickets)} · ${Math.round(row.tickets/total*100)}%</strong></div><div class="progress-track" role="img" aria-label="${esc(row.city)}: ${num(row.tickets)} tickets"><span style="width:${row.tickets/total*100}%"></span></div></div>`).join("") : empty("No city activity", "Confirmed bookings will appear here.")}</div></section></div><section class="panel table-panel"><div class="panel-header"><div><h2>The box office lineup</h2><p>Top movies by confirmed ticket sales</p></div><button class="text-button" data-export>Download booking data</button></div>${data.popular.length ? `<div class="table-scroll"><table><thead><tr><th scope="col">Movie</th><th scope="col">Tickets sold</th><th scope="col">Booking revenue</th><th scope="col">Ticket share</th></tr></thead><tbody>${data.popular.map(row=>`<tr><td><span class="table-title">${esc(row.movie_name)}</span></td><td>${num(row.tickets)}</td><td>${money(row.revenue)}</td><td>${total ? Math.round(row.tickets/total*100) : 0}%</td></tr>`).join("")}</tbody></table></div>` : empty("No ticket sales yet", "Select a different period or create your first booking.")}</section><div class="report-note" style="margin-top:22px">${icon("info")}<span>Revenue includes tickets and concessions minus discounts for confirmed bookings. Concessions: ${money(data.stats.concessions)}. Discounts: ${money(data.stats.discounts)}. Attendance counts every ticket in a checked-in booking. CSV exports include all bookings in your selected date range and city, including cancellations.</span></div>`;
}

function render() {
  if (!data) return;
  $("#content").innerHTML = ({overview, bookings:()=>metrics()+bookingPanel(), movies, attendance, reports}[view])();
  if (view === "bookings" || view === "attendance") updateTable();
  if (view === "movies") movieCards();
}

function navigate() {
  const next = location.hash.slice(1) || "overview";
  view = Object.hasOwn(titles,next) ? next : "overview";
  search = ""; statusFilter = "all"; page = 1;
  const [eyebrow,title,subtitle,label] = titles[view];
  $("#eyebrow").textContent=eyebrow;
  $("#page-title").textContent=title;
  $("#page-subtitle").textContent=subtitle;
  $("#crumb").textContent=label;
  document.title = `${label} · Frame Cinema`;
  document.querySelectorAll("[data-nav]").forEach(a => {
    a.classList.toggle("active",a.dataset.nav===view);
    if (a.dataset.nav===view) a.setAttribute("aria-current","page"); else a.removeAttribute("aria-current");
    a.title=titles[a.dataset.nav][3];
    a.setAttribute("aria-label",titles[a.dataset.nav][3]);
  });
  render();
}

function openBooking(movieId) {
  if (!data) return toast("Wait for the workspace to connect.", true);
  const availableMovies = data.movies.filter(m=>m.status==="NOW_SHOWING" && data.showtimes.some(s=>s.movie_id===m.movie_id));
  if (!availableMovies.length) return toast("Add selling showtimes for a movie to start booking seats.", true);
  if (movieId && !availableMovies.some(m=>m.movie_id===movieId)) return toast("No bookable showtimes are listed for this movie.", true);
  if (!data.customers.length) return toast("Add a guest account in the backend before booking.", true);
  $("#booking-form").reset();
  $("#booking-fields").disabled = false;
  $("#booking-error").hidden = true;
  $("#booking-movie").innerHTML = availableMovies.map(m=>`<option value="${esc(m.movie_id)}">${esc(m.title)}</option>`).join("");
  $("#booking-customer").innerHTML = '<option value="">Choose a guest</option>' + data.customers.map(c=>`<option value="${c.user_id}">${esc(c.full_name)} · ${esc(c.membership_tier)}</option>`).join("");
  if (availableMovies.some(m=>m.movie_id===movieId)) $("#booking-movie").value=movieId;
  $("#booking-dialog").showModal();
  updateBookingCities($("#city").value);
}

function updateBookingCities(preferredCity) {
  const cities = [...new Set(data.showtimes.filter(s=>s.movie_id===$("#booking-movie").value).map(s=>s.city))];
  $("#booking-city").innerHTML = cities.map(c=>`<option>${esc(c)}</option>`).join("");
  if (cities.includes(preferredCity)) $("#booking-city").value=preferredCity;
  updateTheaters();
}

function updateTheaters() {
  const previous = $("#booking-theater").value;
  const theaters = [...new Set(data.showtimes.filter(s=>s.movie_id===$("#booking-movie").value && s.city===$("#booking-city").value).map(s=>s.theater))];
  $("#booking-theater").innerHTML = theaters.map(t=>`<option>${esc(t)}</option>`).join("");
  if (theaters.includes(previous)) $("#booking-theater").value=previous;
  updateBookingShowtimes();
}

function updateBookingShowtimes() {
  const shows = data.showtimes.filter(s=>s.movie_id===$("#booking-movie").value && s.city===$("#booking-city").value && s.theater===$("#booking-theater").value);
  $("#booking-showtime").innerHTML = shows.map(s=>`<option value="${s.showtime_id}" ${s.status==="SOLD_OUT"?"disabled":""}>${esc(screeningLabel(s))}${s.status==="SOLD_OUT"?" · Sold out":""}</option>`).join("");
  const first = shows.find(s=>s.status!=="SOLD_OUT");
  $("#booking-showtime").value = first ? String(first.showtime_id) : "";
  $("#booking-error").hidden = true;
  loadSeatMap();
}

async function loadSeatMap(preserve=false) {
  const request = ++seatRequest, id = $("#booking-showtime").value;
  const previous = preserve ? new Set(selectedSeats) : new Set();
  seatPlan = null; selectedSeats.clear();
  renderSeatSummary();
  if (!id) {
    $("#seat-map").innerHTML = '<p class="seat-empty">No available showtimes for this selection.</p>';
    $("#seat-map").setAttribute("aria-busy","false");
    $("#seat-message").textContent="Choose another cinema or movie.";
    return;
  }
  $("#seat-map").setAttribute("aria-busy","true");
  $("#seat-map").innerHTML='<div class="seat-loading"><span class="spinner"></span>Loading seats…</div>';
  $("#seat-message").textContent="";
  $("#refresh-seats").disabled=true;
  try {
    const result = await api(`/api/showtimes/${encodeURIComponent(id)}/seats`);
    if(request!==seatRequest || !$("#booking-dialog").open)return;
    seatPlan=result;
    const selling=["SELLING","SCHEDULED"].includes(result.showtime.status) && result.showtime.movie_status==="NOW_SHOWING" && result.showtime.theater_active;
    selectedSeats=new Set(result.seats.filter(s=>selling && previous.has(s.seat_id) && s.availability==="AVAILABLE").map(s=>s.seat_id));
    $("#seat-message").textContent=selectedSeats.size!==previous.size ? "Availability changed. Seats no longer available were removed." : "";
    renderSeatMap();
  } catch(error) {
    if(request!==seatRequest || !$("#booking-dialog").open)return;
    $("#seat-map").innerHTML='<p class="seat-empty">Could not load seats. Use refresh to try again.</p>';
    $("#seat-message").textContent=error.message;
  } finally {
    if(request===seatRequest){
      $("#seat-map").setAttribute("aria-busy","false");
      $("#refresh-seats").disabled=false;
      renderSeatSummary();
    }
  }
}

function renderSeatMap() {
  const rows=new Map();
  const selling = ["SELLING","SCHEDULED"].includes(seatPlan.showtime.status) && seatPlan.showtime.movie_status==="NOW_SHOWING" && seatPlan.showtime.theater_active;
  for(const seat of seatPlan.seats){
    if(!rows.has(seat.row_label))rows.set(seat.row_label,[]);
    rows.get(seat.row_label).push(seat);
  }
  $("#seat-map").innerHTML = rows.size ? [...rows].map(([label,seats])=>`<div class="seat-row"><span class="seat-row-label">${esc(label)}</span><div class="seat-row-buttons">${seats.map(seat=>{
    const selected=selectedSeats.has(seat.seat_id), available=seat.availability==="AVAILABLE" && selling;
    const status=available ? (selected?"Selected":"Available") : (!selling?"Unavailable":seat.availability.toLowerCase());
    return `<button type="button" class="seat ${esc(seat.seat_type.toLowerCase())} ${!selling?"unavailable":available?"":esc(seat.availability.toLowerCase())} ${selected?"selected":""}" data-seat="${seat.seat_id}" aria-pressed="${selected}" aria-label="${esc(seatLabel(seat))}, ${seatType(seat)}, ${money(seat.price)}, ${esc(status)}" title="${seatType(seat)} · ${money(seat.price)} · ${esc(status)}" ${available?"":"disabled"}>${esc(seatLabel(seat))}</button>`;
  }).join("")}</div><span class="seat-row-label" aria-hidden="true">${esc(label)}</span></div>`).join("") : '<p class="seat-empty">This auditorium has no configured seats.</p>';
  if(!selling)$("#seat-message").textContent="This showtime is no longer accepting bookings.";
  else if(!seatPlan.seats.some(s=>s.availability==="AVAILABLE"))$("#seat-message").textContent="No available seats remain. Try another showtime.";
}

function renderSeatSummary() {
  const seats = seatPlan ? seatPlan.seats.filter(s=>selectedSeats.has(s.seat_id)) : [];
  $("#seat-count").textContent=`${seats.length} / 8`;
  $("#selected-seats").innerHTML=seats.length ? seats.map(s=>`<div class="seat-summary-item"><span><strong>${esc(seatLabel(s))}</strong><small>${seatType(s)}</small></span><span>${money(s.price)}</span></div>`).join("") : '<p>Select seats from the plan.</p>';
  const subtotal=seats.reduce((sum,s)=>sum+Number(s.price),0);
  const form=$("#booking-form"), gross=subtotal+Number(form.elements.concession_amount.value);
  form.elements.discount_amount.max=String(gross);
  $("#seat-subtotal").textContent=money(subtotal);
  $("#booking-total").textContent=money(Math.max(0,gross-Number(form.elements.discount_amount.value)));
  $("#booking-submit").disabled=busy || !seats.length;
}

function toggleSeat(id) {
  if(!seatPlan || busy)return;
  const seat=seatPlan.seats.find(s=>s.seat_id===id);
  if(!seat || seat.availability!=="AVAILABLE")return;
  if(selectedSeats.has(id))selectedSeats.delete(id);
  else {
    if(selectedSeats.size===8){$("#seat-message").textContent="You can book up to 8 seats at a time.";return;}
    selectedSeats.add(id);
  }
  $("#seat-message").textContent="";
  $("#booking-error").hidden=true;
  renderSeatMap();renderSeatSummary();
  $(`[data-seat="${id}"]`)?.focus({preventScroll:true});
}

function showDetail(row, justCreated=false) {
  const el = $("#detail-dialog");
  el.innerHTML = `<div class="dialog-header"><div><div class="eyebrow">${justCreated ? "YOU’RE ALL BOOKED" : "YOUR CINEMA TICKET"}</div><h2 id="detail-title">${justCreated ? "Let the story begin." : "Booking details"}</h2></div><button class="icon-button" data-close aria-label="Close booking details">${icon("close")}</button></div><div class="ticket-detail"><span class="ticket-code">${esc(row.booking_id)}</span><h3>${esc(row.movie_name)}</h3>${statusBadge(row,true)}${row.showtime_id ? `<p class="ticket-screening">${esc(row.customer_name)}<br>${esc(screeningLabel(row))}</p>` : ""}<dl><div><dt>Cinema</dt><dd>${esc(row.theater)}</dd></div><div><dt>City</dt><dd>${esc(row.city)}</dd></div><div><dt>Tickets</dt><dd>${num(row.tickets)} ${Number(row.tickets)===1?"guest":"guests"}</dd></div><div><dt>Ticket subtotal</dt><dd>${money(row.ticket_subtotal ?? row.tickets*row.ticket_price)}</dd></div><div><dt>Concessions</dt><dd>${money(row.concession_amount)}</dd></div><div><dt>Discount</dt><dd>${money(row.discount_amount)}</dd></div><div><dt>Booked at</dt><dd>${esc(dateTime(row.booking_time))}</dd></div><div><dt>Check-in time</dt><dd>${row.checked_in_at ? esc(dateTime(row.checked_in_at)) : "Not checked in"}</dd></div></dl><div class="booking-total"><span>Total amount</span><strong>${money(row.total_amount)}</strong></div><div class="ticket-seats">${row.seats?.length ? `<h3>Reserved seats</h3>${row.seats.map(s=>`<div class="seat-summary-item"><span><strong>${esc(seatLabel(s))}</strong><small>${seatType(s)}</small></span><span>${money(s.price)}</span></div>`).join("")}` : `<p>${row.showtime_id && row.booking_status==="CANCELLED" ? "Seat assignments released." : "No seating recorded for this older booking."}</p>`}</div><p class="ticket-checkin">Check-in admits all ${num(row.tickets)} ${Number(row.tickets)===1?"guest":"guests"} in this booking.</p></div><div class="dialog-footer"><button class="button secondary" data-print>${icon("print")}Print ticket</button>${row.booking_status==="CONFIRMED" && !row.checked_in_at ? `<button class="button primary" data-checkin="${esc(row.booking_id)}">${icon("check")}Check in</button>` : '<button class="button primary" data-close>Done</button>'}</div>`;
  if (!el.open) el.showModal();
}

async function viewDetail(id) {
  try { showDetail(await api(`/api/bookings/${encodeURIComponent(id)}`)); }
  catch (error) { toast(error.message,true); }
}

async function checkIn(id, button) {
  if (busy) return;
  busy=true;
  if (button) button.disabled=true;
  try {
    const row=await api(`/api/bookings/${encodeURIComponent(id)}/check-in`,{});
    if ($("#detail-dialog").open) showDetail(row);
    toast(`${num(row.tickets)} ${Number(row.tickets)===1?"guest is":"guests are"} checked in. Enjoy the show!`);
    await load();
  } catch(error) { toast(error.message,true); }
  finally {busy=false;if(button?.isConnected)button.disabled=false;}
}

function exportCSV() { window.location.assign(`/api/export?${query()}`); }

document.addEventListener("click", event => {
  const button=event.target.closest("button");
  if(!button || button.disabled) return;
  if(button.hasAttribute("data-close")) {if(busy && button.closest("#booking-dialog"))return;button.closest("dialog").close();return;}
  if(button.hasAttribute("data-seat")) {toggleSeat(Number(button.dataset.seat));return;}
  if(button.hasAttribute("data-detail")) {viewDetail(button.dataset.detail);return;}
  if(button.hasAttribute("data-checkin")) {checkIn(button.dataset.checkin,button);return;}
  if(button.hasAttribute("data-book-movie")) {openBooking(button.dataset.bookMovie);return;}
  if(button.hasAttribute("data-export")) {exportCSV();return;}
  if(button.hasAttribute("data-print")) {window.print();return;}
  if(button.hasAttribute("data-page")) {page=Number(button.dataset.page);updateTable();return;}
  if(button.hasAttribute("data-status")) {
    statusFilter=button.dataset.status;page=1;
    document.querySelectorAll("[data-status]").forEach(el=>{el.classList.toggle("active",el.dataset.status===statusFilter);el.setAttribute("aria-pressed",String(el.dataset.status===statusFilter));});
    updateTable();return;
  }
  if(button.hasAttribute("data-cancel")) {pendingCancel=button.dataset.cancel;$("#confirm-error").hidden=true;$("#confirm-dialog").showModal();}
});

document.addEventListener("input", event => {
  if(event.target.id==="booking-search") {search=event.target.value;page=1;clearTimeout(searchTimer);searchTimer=setTimeout(updateTable,100);}
  if(event.target.id==="movie-search") {search=event.target.value;movieCards();}
  if(event.target.closest("#booking-form")) renderSeatSummary();
});

document.addEventListener("submit", async event => {
  if(event.target.id==="lookup-form") {
    event.preventDefault();
    const id=$("#lookup-id").value.trim();
    if(id) {
      const button=event.target.querySelector("button");button.disabled=true;
      await viewDetail(id);button.disabled=false;
    }
  }
});

$("#booking-form").addEventListener("submit",async event=>{
  event.preventDefault();
  if(busy || !selectedSeats.size)return;
  const form=new FormData(event.target);
  const payload={showtime_id:Number($("#booking-showtime").value),user_id:Number($("#booking-customer").value),seat_ids:[...selectedSeats],concession_amount:Number(form.get("concession_amount")),discount_amount:Number(form.get("discount_amount"))};
  busy=true;$("#booking-fields").disabled=true;$("#booking-submit").disabled=true;$("#booking-error").hidden=true;
  try {
    const row=await api("/api/bookings",payload);
    await load();
    $("#booking-dialog").close();
    showDetail(row,true);toast("Seats confirmed and saved.");
  }catch(error){
    if(error.status===409)await loadSeatMap();
    $("#booking-error").textContent=error.message;
    $("#booking-error").hidden=false;
  }finally{
    busy=false;$("#booking-fields").disabled=false;renderSeatSummary();
  }
});

$("#confirm-cancel").addEventListener("click",async()=>{
  if(!pendingCancel || busy)return;
  busy=true;$("#confirm-cancel").disabled=true;
  try{
    await api(`/api/bookings/${encodeURIComponent(pendingCancel)}/cancel`,{});
    $("#confirm-dialog").close();toast("Booking cancelled. Your totals have been updated.");await load();
  }catch(error){$("#confirm-error").textContent=error.message;$("#confirm-error").hidden=false;}
  finally{busy=false;$("#confirm-cancel").disabled=false;}
});
$("#new-booking").addEventListener("click",()=>openBooking());
$("#booking-city").addEventListener("change",updateTheaters);
$("#booking-movie").addEventListener("change",()=>updateBookingCities($("#booking-city").value));
$("#booking-theater").addEventListener("change",updateBookingShowtimes);
$("#booking-showtime").addEventListener("change",()=>loadSeatMap());
$("#refresh-seats").addEventListener("click",()=>loadSeatMap(true));
$("#booking-dialog").addEventListener("close",()=>{seatRequest++;seatPlan=null;selectedSeats.clear();});
$("#booking-dialog").addEventListener("cancel",event=>{if(busy)event.preventDefault();});
$("#refresh").addEventListener("click",()=>load(true));
$("#export").addEventListener("click",exportCSV);
[$("#period"),$("#city")].forEach(el=>el.addEventListener("change",()=>{page=1;load();}));
window.addEventListener("hashchange",()=>{navigate();window.scrollTo({top:0});});
document.addEventListener("visibilitychange",()=>{if(!document.hidden && !document.querySelector("dialog[open]"))load();});
setInterval(()=>{if(!document.hidden && !document.querySelector("dialog[open]") && !document.querySelector("input:focus"))load();},30000);
$("#today").textContent=new Date().toLocaleDateString("en-GB",{weekday:"short",day:"numeric",month:"short",year:"numeric"});
hydrateIcons();
navigate();
load();
