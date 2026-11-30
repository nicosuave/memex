const providers = document.querySelectorAll("[data-provider]");
const stop = document.querySelector("#stop");
const statusText = document.querySelector("#status");

async function send(message) {
  try {
    const state = await chrome.runtime.sendMessage(message);
    for (const button of providers) button.disabled = state.running;
    stop.hidden = !state.running;
    statusText.textContent = state.message;
  } catch (error) {
    statusText.textContent = error.message;
  }
}
for (const button of providers) {
  button.onclick = () => send({ type: "start", provider: button.dataset.provider });
}
stop.onclick = () => send({ type: "stop" });
void send({ type: "status" });
setInterval(() => send({ type: "status" }), 1000);
