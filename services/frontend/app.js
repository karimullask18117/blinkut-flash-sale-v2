const STORE_ID = 'store-web';
const products = [
  { id: 'prod-headphones', name: 'Studio ANC Headphones', category: 'audio', price: 1499, oldPrice: 5999, stock: 100, description: 'Adaptive noise cancellation with 40-hour battery.', art: 'headphones' },
  { id: 'prod-speaker', name: 'Pocket Smart Speaker', category: 'audio', price: 899, oldPrice: 2499, stock: 100, description: 'Room-filling sound with voice assistant support.', art: 'speaker' },
  { id: 'prod-lamp', name: 'Halo Ambient Lamp', category: 'home', price: 699, oldPrice: 1899, stock: 100, description: 'Warm dimmable light with touch control.', art: 'lamp' },
  { id: 'prod-cooker', name: 'Mini Electric Cooker', category: 'home', price: 1299, oldPrice: 3299, stock: 100, description: 'Compact one-touch cooking for fast evenings.', art: 'cooker' },
  { id: 'prod-charger', name: 'PowerGo 65W Charger', category: 'mobile', price: 799, oldPrice: 1999, stock: 100, description: 'Fast charging for laptop and phone in one adapter.', art: 'charger' },
  { id: 'prod-watch', name: 'Pulse Smart Watch', category: 'mobile', price: 1799, oldPrice: 4999, stock: 100, description: 'Health tracking with a vivid always-on display.', art: 'watch' },
];

const state = { token: null, reservations: [], activeFilter: 'all' };
const grid = document.getElementById('productGrid');
const toast = document.getElementById('toast');

function artSvg(type) {
  const common = 'viewBox="0 0 180 150" aria-hidden="true"';
  if (type === 'headphones') return `<svg ${common}><rect x="39" y="43" width="102" height="74" rx="37" fill="none" stroke="#151b2b" stroke-width="12"/><rect x="31" y="67" width="29" height="50" rx="12" fill="#151b2b"/><rect x="120" y="67" width="29" height="50" rx="12" fill="#151b2b"/></svg>`;
  if (type === 'speaker') return `<svg ${common}><rect x="53" y="28" width="74" height="104" rx="25" fill="#151b2b"/><circle cx="90" cy="74" r="24" fill="none" stroke="#f4ce55" stroke-width="8"/><circle cx="90" cy="74" r="7" fill="#f4ce55"/></svg>`;
  if (type === 'lamp') return `<svg ${common}><path d="M58 92h64l-12-52H70z" fill="#f4ce55"/><rect x="86" y="92" width="8" height="32" fill="#151b2b"/><rect x="66" y="122" width="48" height="8" rx="4" fill="#151b2b"/></svg>`;
  if (type === 'cooker') return `<svg ${common}><rect x="42" y="42" width="96" height="82" rx="18" fill="#151b2b"/><rect x="56" y="56" width="68" height="38" rx="10" fill="#f4ce55"/><circle cx="90" cy="108" r="6" fill="#f4ce55"/></svg>`;
  if (type === 'charger') return `<svg ${common}><rect x="54" y="35" width="72" height="96" rx="18" fill="#151b2b"/><rect x="72" y="53" width="36" height="52" rx="8" fill="#f4ce55"/><path d="M90 58v42M75 79h30" stroke="#151b2b" stroke-width="5"/></svg>`;
  return `<svg ${common}><rect x="55" y="23" width="70" height="108" rx="24" fill="#151b2b"/><rect x="65" y="38" width="50" height="72" rx="13" fill="#f4ce55"/><circle cx="90" cy="122" r="4" fill="#f4ce55"/></svg>`;
}

function money(value) {
  return `₹${value.toLocaleString('en-IN')}`;
}

function showToast(message) {
  toast.textContent = message;
  toast.classList.add('show');
  clearTimeout(showToast.timer);
  showToast.timer = setTimeout(() => toast.classList.remove('show'), 2800);
}

async function api(path, options = {}) {
  const response = await fetch(path, {
    ...options,
    headers: { 'Content-Type': 'application/json', ...(options.headers || {}) },
  });
  const body = await response.json().catch(() => ({}));
  if (!response.ok) {
    const error = new Error(body.detail || `Request failed (${response.status})`);
    error.status = response.status;
    throw error;
  }
  return body;
}

async function seedStock() {
  const user = `web-${Date.now()}`;
  const results = await Promise.all(products.map((product) => api('/api/eval/setup', {
    method: 'POST',
    body: JSON.stringify({ store_id: STORE_ID, product_id: product.id, stock: product.stock, users: [user] }),
  })));
  state.token = results[0].users[0].token;
  products.forEach((product) => { product.available = product.stock; });
  renderProducts();
  showToast('Demo stock refreshed');
}

function renderProducts() {
  const visible = products.filter((p) => state.activeFilter === 'all' || p.category === state.activeFilter);
  grid.innerHTML = visible.map((p) => `
    <article class="product-card" data-category="${p.category}">
      <div class="product-visual">
        <span class="stock-badge">${p.available ?? p.stock} units left</span>
        ${artSvg(p.art)}
      </div>
      <div class="product-info">
        <h3>${p.name}</h3>
        <p>${p.description}</p>
        <div class="price-row">
          <strong>${money(p.price)} <span>${money(p.oldPrice)}</span></strong>
          <button class="reserve-button" data-product="${p.id}" ${(p.available ?? p.stock) <= 0 ? 'disabled' : ''}>Reserve</button>
        </div>
      </div>
    </article>
  `).join('');
  grid.querySelectorAll('.reserve-button').forEach((button) => button.addEventListener('click', () => reserve(button.dataset.product)));
}

async function reserve(productId) {
  const product = products.find((p) => p.id === productId);
  const button = grid.querySelector(`[data-product="${productId}"]`);
  if (!state.token) await seedStock();
  button.disabled = true;
  button.textContent = 'Reserving...';
  try {
    const body = await api('/api/cart/reserve', {
      method: 'POST',
      headers: { Authorization: `Bearer ${state.token}` },
      body: JSON.stringify({ store_id: STORE_ID, product_id: productId, qty: 1 }),
    });
    product.available = Math.max(0, (product.available ?? product.stock) - 1);
    state.reservations.push({ reservation_id: body.reservation_id, product, status: 'HELD' });
    updateCart();
    renderProducts();
    showToast(`${product.name} reserved`);
  } catch (error) {
    showToast(error.status === 409 ? 'Sold out — this product is gone' : error.message);
    button.disabled = false;
    button.textContent = 'Reserve';
  }
}

function updateCart() {
  document.getElementById('cartCount').textContent = state.reservations.length;
  const items = document.getElementById('drawerItems');
  if (!state.reservations.length) {
    items.innerHTML = '<div class="drawer-item"><strong>Your basket is empty</strong><span>Reserve a product to start checkout.</span></div>';
    return;
  }
  items.innerHTML = state.reservations.map((r, index) => `
    <div class="drawer-item"><strong>${r.product.name}</strong><span>Reservation ${r.reservation_id.slice(-8)} · Held for 5 minutes</span></div>
  `).join('') + '<button class="button button-primary checkout-button" id="checkoutButton">Checkout now →</button>';
  document.getElementById('checkoutButton').addEventListener('click', checkout);
}

async function checkout() {
  const reservation = state.reservations.at(-1);
  if (!reservation) return;
  const button = document.getElementById('checkoutButton');
  button.disabled = true;
  button.textContent = 'Creating order...';
  try {
    const order = await api('/api/checkout', {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${state.token}`,
        'Idempotency-Key': `web-${reservation.reservation_id}`,
      },
      body: JSON.stringify({ reservation_id: reservation.reservation_id }),
    });
    reservation.order_id = order.id;
    reservation.status = order.status;
    renderOrder(reservation);
    closeDrawer();
    showToast('Order created — payment is processing');
    pollOrder(reservation);
  } catch (error) {
    showToast(error.message);
    button.disabled = false;
    button.textContent = 'Checkout now →';
  }
}

function renderOrder(reservation) {
  document.getElementById('orderCard').innerHTML = `
    <p>${reservation.product.name}</p>
    <span>Order ${reservation.order_id} · Reservation ${reservation.reservation_id.slice(-8)}</span>
    <div class="order-status">${reservation.status === 'CONFIRMED' ? '✓ Payment confirmed' : '◌ Payment processing'}</div>
  `;
}

async function pollOrder(reservation) {
  for (let attempt = 0; attempt < 12; attempt += 1) {
    await new Promise((resolve) => setTimeout(resolve, 1000));
    try {
      const order = await api(`/api/orders/${reservation.order_id}`, {
        headers: { Authorization: `Bearer ${state.token}` },
      });
      reservation.status = order.status;
      renderOrder(reservation);
      if (order.status === 'CONFIRMED' || order.status === 'FAILED') {
        showToast(order.status === 'CONFIRMED' ? 'Payment confirmed' : 'Payment failed — reservation released');
        return;
      }
    } catch (_) {
      // Keep polling while the async payment callback is in flight.
    }
  }
}

function openDrawer() {
  document.getElementById('cartDrawer').classList.add('open');
  document.getElementById('drawerBackdrop').classList.add('open');
}
function closeDrawer() {
  document.getElementById('cartDrawer').classList.remove('open');
  document.getElementById('drawerBackdrop').classList.remove('open');
}

document.getElementById('cartButton').addEventListener('click', openDrawer);
document.getElementById('closeDrawer').addEventListener('click', closeDrawer);
document.getElementById('drawerBackdrop').addEventListener('click', closeDrawer);
document.getElementById('resetDemo').addEventListener('click', seedStock);
document.querySelectorAll('.filter-tabs button').forEach((button) => button.addEventListener('click', () => {
  state.activeFilter = button.dataset.filter;
  document.querySelectorAll('.filter-tabs button').forEach((b) => b.classList.toggle('active', b === button));
  renderProducts();
}));

setInterval(() => {
  document.getElementById('liveClock').textContent = new Date().toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
}, 1000);

renderProducts();
updateCart();
seedStock().catch((error) => showToast(`Demo setup failed: ${error.message}`));
