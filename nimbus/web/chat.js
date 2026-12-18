const $ = selector => document.querySelector(selector);
const thread = $("#thread");
const question = $("#question");
const login = $("#login");
const facts = $("#facts");
let username = "";
let session = crypto.randomUUID();

async function request(path, body, headers = {}) {
  if (username) headers["X-Nimbus-User"] = username;
  const options = {headers};
  if (body) {
    headers["Content-Type"] = "application/json";
    options.method = "POST";
    options.body = JSON.stringify(body);
  }
  const response = await fetch(path, options);
  if (response.status === 401) {
    if (path === "/login") throw new Error("Проверьте имя пользователя и токен.");
    location.reload();
    throw new Error("Сеанс завершён. Войдите заново.");
  }
  if (response.status === 409) throw new Error("Дождитесь завершения предыдущего запроса.");
  if (!response.ok) throw new Error("Ошибка сервиса (" + response.status + ").");
  return response;
}

function errorMessage(error) {
  return error instanceof TypeError ? "Не удалось связаться с сервисом." : error.message;
}

for (const dialog of document.querySelectorAll("dialog")) {
  dialog.querySelector(".cancel").onclick = () => dialog.close();
  dialog.onclose = () => {
    dialog.querySelector("form")?.reset();
    dialog.querySelector("[role=alert], pre").textContent = "";
  };
}

function openForm(dialog, submit, onSuccess) {
  const form = dialog.querySelector("form");
  const alert = dialog.querySelector("[role=alert]");
  dialog.showModal();
  form.onsubmit = async event => {
    event.preventDefault();
    const buttons = form.querySelectorAll("button");
    if (!event.submitter || event.submitter.disabled) return;
    buttons.forEach(button => button.disabled = true);
    dialog.oncancel = event => event.preventDefault();
    try {
      await submit(event.submitter.value);
      dialog.close();
      onSuccess?.();
    } catch (error) {
      alert.textContent = errorMessage(error);
    } finally {
      buttons.forEach(button => button.disabled = false);
      dialog.oncancel = null;
    }
  };
}

function showAccount(user) {
  username = user.user_id;
  $("#account span").textContent = username + " · Выйти";
}

function withLogin(action) {
  if (username) return action();
  openForm(login, async () => {
    const name = $("#username").value.trim().toLowerCase();
    const secret = $("#token").value.trim();
    if (!/^[!-~]+$/.test(name) || !/^[!-~]+$/.test(secret)) {
      throw new Error("Проверьте имя пользователя и токен.");
    }
    const response = await request("/login", {}, {
      "X-Nimbus-User": name, Authorization: "Bearer " + secret
    });
    showAccount(await response.json());
  }, action);
}

function showThread(visible) {
  thread.hidden = !visible;
  $("#welcome").hidden = $("#examples").hidden = visible;
}

$("#new").onclick = () => {
  session = crypto.randomUUID();
  thread.replaceChildren();
  showThread(false);
  question.value = "";
  question.focus();
};
$("#account").onclick = async () => {
  if (!username) return withLogin(() => question.focus());
  setBusy(true);
  try {
    await request("/logout", {});
    location.reload();
  } catch (error) {
    setBusy(false);
    window.alert(errorMessage(error));
  }
};
for (const example of document.querySelectorAll("#examples button")) {
  example.onclick = () => {
    question.value = example.dataset.text;
    question.focus();
  };
}

function append(parent, tag, text, className = "") {
  const element = document.createElement(tag);
  element.className = className;
  element.textContent = text;
  parent.append(element);
  return element;
}

$("#memory").onclick = () => withLogin(() => openForm(facts, saveMemory));

async function saveMemory(action) {
  const key = $("#key").value.trim();
  const forget = action === "forget";
  const value = forget ? null : $("#value").value.trim();
  if (!key) throw new Error("Укажите ключ.");
  if (!forget && !value) throw new Error("Укажите значение для сохранения.");

  await request("/memory", {key, value});
  showThread(true);
  append(thread, "p", (forget ? "Удалено из памяти: " : "Сохранено в памяти: ") + key, "notice");
  thread.scrollTop = thread.scrollHeight;
}

async function showTrace(id) {
  const output = $("#trace pre");
  output.textContent = "Загружаю…";
  $("#trace").showModal();
  try {
    const response = await request("/requests/" + encodeURIComponent(id));
    output.textContent = JSON.stringify(await response.json(), null, 2);
  } catch (error) {
    output.textContent = errorMessage(error);
  }
}

// Граница сетевого фрагмента может проходить внутри символа или события.
async function* events(response) {
  let buffer = "";
  for await (const chunk of response.body.pipeThrough(new TextDecoderStream())) {
    const frames = (buffer + chunk).split("\n\n");
    buffer = frames.pop();
    for (const frame of frames) {
      if (frame.startsWith("data:")) yield JSON.parse(frame.slice(5));
    }
  }
}

function setBusy(busy) {
  for (const button of document.querySelectorAll("header button, #composer button, .confirm")) {
    button.disabled = busy;
  }
}

async function send(payload) {
  showThread(true);
  setBusy(true);
  const user = append(thread, "article", "", "user");
  append(user, "p", payload.text || "Подтверждаю создание обращения");
  const reply = append(thread, "article", "", "assistant");
  append(reply, "strong", "Нимбус");
  const answer = append(reply, "p", "Отвечаю…");
  thread.scrollTop = thread.scrollHeight;
  let requestId;
  let text = "";
  try {
    const response = await request(payload.proposal_id ? "/confirm" : "/chat", {
      ...payload, session, idempotency_key: crypto.randomUUID()
    });
    for await (const event of events(response)) {
      if (event.type === "start") requestId = event.request_id;
      if (event.type === "text") {
        text += event.text;
        answer.textContent = text;
        thread.scrollTop = thread.scrollHeight;
      }
      if (event.type === "error") {
        if (event.code === "stale_proposal") {
          $(".confirm")?.remove();
          throw new Error("Черновик устарел. Создайте новое обращение.");
        }
        throw new Error("Не удалось завершить запрос (" + event.code + ").");
      }
      if (event.type === "done") {
        if (event.proposal_id) {
          $(".confirm")?.remove();
          if (!event.ticket_id) {
            const confirm = append(reply, "button", "Подтвердить обращение", "primary confirm");
            confirm.onclick = () => send({proposal_id: event.proposal_id});
          }
        }
        return;
      }
    }
    throw new Error("Связь прервалась. Ответ может быть неполным.");
  } catch (error) {
    if (!text) answer.remove();
    append(reply, "p", errorMessage(error), "error");
  } finally {
    if (requestId) {
      const trace = append(reply, "button", "Трейс запроса", "quiet");
      trace.onclick = () => showTrace(requestId);
    }
    setBusy(false);
    thread.scrollTop = thread.scrollHeight;
  }
}

$("#composer").onsubmit = event => {
  event.preventDefault();
  const text = question.value.trim();
  if (!text || $("#send").disabled) return;
  withLogin(() => {
    question.value = "";
    question.focus();
    send({text});
  });
};
question.onkeydown = event => {
  if (event.key === "Enter" && !event.shiftKey && !event.isComposing) {
    event.preventDefault();
    $("#composer").requestSubmit();
  }
};

setBusy(true);
try {
  const response = await fetch("/me", {cache: "no-store"});
  if (response.ok) showAccount(await response.json());
} catch (error) {
  window.alert(errorMessage(error));
} finally {
  setBusy(false);
}
