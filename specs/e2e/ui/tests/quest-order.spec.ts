import { test, expect } from '../fixtures.ts';
import { Deleted, QuestOrder } from '../../../../src/utils/quest.ts';

type Page = {
  evaluate: <R>(script: string) => Promise<R>;
  waitForSelector: (sel: string, timeout: number) => Promise<void>;
  waitForFunction: (script: string, timeout: number) => Promise<unknown>;
  isVisible: (sel: string) => Promise<boolean>;
  click: (sel: string) => Promise<void>;
  press: (sel: string, key: string) => Promise<void>;
};

async function fillTextarea(tauriPage: Page, selector: string, value: string): Promise<void> {
  await tauriPage.evaluate(`(() => {
    const el = document.querySelector(${JSON.stringify(selector)});
    if (!(el instanceof HTMLInputElement || el instanceof HTMLTextAreaElement)) {
      throw new Error('text control not found for selector: ' + ${JSON.stringify(selector)});
    }
    el.focus();
    const prototype = el instanceof HTMLInputElement ? HTMLInputElement.prototype : HTMLTextAreaElement.prototype;
    const setter = Object.getOwnPropertyDescriptor(prototype, 'value')?.set;
    if (!setter) throw new Error('text control setter is unavailable');
    setter.call(el, ${JSON.stringify(value)});
    el.dispatchEvent(new Event('input', { bubbles: true }));
    el.dispatchEvent(new Event('change', { bubbles: true }));
  })()`);
}

async function openQuestsView(tauriPage: Page): Promise<void> {
  await tauriPage.waitForSelector('nav.nav a[href="#/main"]', 30_000);
  await tauriPage.click('nav.nav a[href="#/main"]');
  await tauriPage.evaluate(`(() => { window.location.hash = '#/quests'; })()`);
  await tauriPage.waitForSelector('[data-testid="chat-input"]', 30_000);
}

async function createQuest(tauriPage: Page, title: string): Promise<void> {
  await fillTextarea(tauriPage, '[data-testid="chat-input"]', title);
  await tauriPage.waitForFunction(`(() => {
    const input = document.querySelector('[data-testid="chat-input"]');
    const submit = document.querySelector('[data-testid="chat-submit"]');
    return input?.value === ${JSON.stringify(title)} && submit instanceof HTMLButtonElement && !submit.disabled;
  })()`, 10_000);
  await tauriPage.press('[data-testid="chat-input"]', 'Enter');
  await tauriPage.waitForFunction(`(() => {
    const rows = Array.from(document.querySelectorAll('.quest-row-surface'));
    return rows.some((r) => r.textContent && r.textContent.includes(${JSON.stringify(title)}));
  })()`, 10_000);
}

/** The titles of `titles` in the order of the rows on the page. */
async function rowOrder(tauriPage: Page, titles: string[]): Promise<string[]> {
  return tauriPage.evaluate<string[]>(`(() => {
    const titles = ${JSON.stringify(titles)};
    return Array.from(document.querySelectorAll('.quest-row-surface'))
      .map((row) => titles.find((title) => row.textContent?.includes(title)))
      .filter((title) => title !== undefined);
  })()`);
}

function questPointer(title: string, pointerType: 'mouse' | 'touch', action: string): string {
  return `(() => {
    const rows = Array.from(document.querySelectorAll('.quest-row-surface'));
    const find = (text) => rows.find((row) => row.textContent?.includes(text));
    const row = find(${JSON.stringify(title)});
    const checkbox = row?.querySelector('.quest-check');
    if (!row || !checkbox) throw new Error('Quest row or checkbox not found');
    const send = (target, type, position = target, button = 0) => {
      const {left, top, width, height} = position.getBoundingClientRect();
      return target.dispatchEvent(new PointerEvent(type, {
        bubbles: true, cancelable: true, pointerId: 7, isPrimary: true, pointerType: ${JSON.stringify(pointerType)},
        button, buttons: type === 'pointerdown' || type === 'pointermove' ? 1 : 0,
        clientX: left + width / 2, clientY: top + height / 2, detail: type === 'click' ? 1 : 0,
      }));
    };
    ${action}
  })()`;
}

const contextMenu = '[data-testid="context-menu"], [data-testid="context-menu-sheet"]';

test('a quest dragged from its checkbox with the mouse gets its new place in the stored order', async ({ tauriPage }) => {
  const stamp = Date.now();
  const titles = [`e2e order one ${stamp}`, `e2e order two ${stamp}`, `e2e order three ${stamp}`];
  await openQuestsView(tauriPage);
  for (const title of titles) {
    await createQuest(tauriPage, title);
  }
  // A new quest goes to the bottom of the list.
  expect(await rowOrder(tauriPage, titles)).toEqual(titles);

  await tauriPage.evaluate(questPointer(titles[2], 'mouse', `send(checkbox, 'pointerdown');`));
  await tauriPage.waitForSelector('.quest-row-dragging', 3_000);
  const click = await tauriPage.evaluate(questPointer(titles[2], 'mouse', `
    const target = find(${JSON.stringify(titles[0])});
    send(checkbox, 'pointermove', target);
    send(checkbox, 'pointerup', target);
    return send(checkbox, 'click', target);
  `));
  expect(click).toBe(false);
  const moved = [titles[2], titles[0], titles[1]];
  await tauriPage.waitForFunction(`(() => {
    const titles = ${JSON.stringify(moved)};
    const order = Array.from(document.querySelectorAll('.quest-row-surface'))
      .map((row) => titles.find((title) => row.textContent?.includes(title)))
      .filter((title) => title !== undefined);
    return JSON.stringify(order) === JSON.stringify(titles);
  })()`, 10_000);

  // The list shows the move before the backend answers, so wait until the
  // stored rank keys give the same order.
  await expect.poll(() => tauriPage.evaluate<string[]>(`(async () => {
    const titles = ${JSON.stringify(titles)};
    const quests = await window.__TAURI__.core.invoke('quest_list', {
      input: {
        filter: { deleted: ${JSON.stringify(Deleted.Exclude)} },
        order_by: ${JSON.stringify(QuestOrder.Rank)},
        page: null,
      },
    });
    return quests
      .filter((quest) => titles.includes(quest.title))
      .sort((a, b) => (a.order_rank < b.order_rank ? -1 : a.order_rank > b.order_rank ? 1 : 0))
      .map((quest) => quest.title);
  })()`), { message: 'the stored order is not the order of the drop', timeout: 10_000 }).toEqual(moved);
});

test('holding the quest body opens the context menu without moving the quest', async ({ tauriPage }) => {
  const stamp = Date.now();
  const titles = [`e2e quest body one ${stamp}`, `e2e quest body two ${stamp}`];
  await openQuestsView(tauriPage);
  for (const title of titles) await createQuest(tauriPage, title);

  for (const pointerType of ['mouse', 'touch'] as const) {
    await tauriPage.evaluate(questPointer(titles[1], pointerType, `send(row, 'pointerdown');`));
    await tauriPage.waitForSelector(contextMenu, 3_000);
    await tauriPage.evaluate(questPointer(titles[1], pointerType, `
      send(row, 'pointermove', find(${JSON.stringify(titles[0])}));
    `));
    expect(await tauriPage.isVisible('.quest-row-dragging')).toBe(false);
    expect(await rowOrder(tauriPage, titles)).toEqual(titles);
    const click = await tauriPage.evaluate(questPointer(titles[1], pointerType, `
      send(row, 'pointerup');
      return send(row, 'click');
    `));
    expect(click).toBe(false);
    expect(await rowOrder(tauriPage, titles)).toEqual(titles);
    await tauriPage.press('body', 'Escape');
    await expect.poll(() => tauriPage.isVisible(contextMenu)).toBe(false);
    if (pointerType === 'touch') {
      await tauriPage.evaluate(questPointer(titles[1], pointerType, `
        return new Promise(resolve => setTimeout(() => {
          resolve(row.dispatchEvent(new MouseEvent('contextmenu', { bubbles: true, cancelable: true, button: 2 })));
        }, 600));
      `));
      expect(await tauriPage.isVisible(contextMenu)).toBe(false);
    }
  }
});

test('a touch hold on the checkbox does not open the menu and can be canceled', async ({ tauriPage }) => {
  const title = `e2e quest checkbox ${Date.now()}`;
  await openQuestsView(tauriPage);
  await createQuest(tauriPage, title);

  await tauriPage.evaluate(questPointer(title, 'touch', `send(checkbox, 'pointerdown');`));
  await tauriPage.waitForSelector('.quest-row-dragging', 3_000);
  const nativeMenu = await tauriPage.evaluate(questPointer(title, 'touch', `return send(checkbox, 'contextmenu', checkbox, 2);`));
  expect(nativeMenu).toBe(false);
  expect(await tauriPage.isVisible(contextMenu)).toBe(false);
  expect(await tauriPage.isVisible('.quest-row-dragging')).toBe(true);
  const move = await tauriPage.evaluate(questPointer(title, 'touch', `
    return checkbox.dispatchEvent(new Event('touchmove', { bubbles: true, cancelable: true }));
  `));
  expect(move).toBe(false);
  await tauriPage.evaluate(questPointer(title, 'touch', `send(checkbox, 'pointercancel');`));
  expect(await tauriPage.isVisible('.quest-row-dragging')).toBe(false);
  const canceledMenu = await tauriPage.evaluate(questPointer(title, 'touch', `return send(checkbox, 'contextmenu', checkbox, 2);`));
  expect(canceledMenu).toBe(false);
  expect(await tauriPage.isVisible(contextMenu)).toBe(false);

  await tauriPage.evaluate(questPointer(title, 'touch', `
    checkbox.focus();
    checkbox.dispatchEvent(new KeyboardEvent('keydown', { key: 'ContextMenu', bubbles: true }));
    checkbox.dispatchEvent(new MouseEvent('contextmenu', { bubbles: true, cancelable: true, button: 2 }));
  `));
  await tauriPage.waitForSelector(contextMenu, 3_000);
  await tauriPage.press('body', 'Escape');

  const scroll = await tauriPage.evaluate(questPointer(title, 'touch', `
    send(checkbox, 'pointerdown');
    send(checkbox, 'pointermove', row);
    const scroll = checkbox.dispatchEvent(new Event('touchmove', { bubbles: true, cancelable: true }));
    send(checkbox, 'pointercancel');
    return scroll;
  `));
  expect(scroll).toBe(true);

  await tauriPage.evaluate(questPointer(title, 'mouse', `
    send(checkbox, 'pointerdown', checkbox, 2);
    send(checkbox, 'contextmenu', checkbox, 2);
  `));
  await tauriPage.waitForSelector(contextMenu, 3_000);
  await tauriPage.press('body', 'Escape');

  await tauriPage.evaluate(questPointer(title, 'touch', `
    send(checkbox, 'pointerdown');
    send(checkbox, 'pointerup');
    send(checkbox, 'click');
  `));
  await expect.poll(() => rowOrder(tauriPage, [title])).toEqual([]);

  await tauriPage.click('nav.nav a[href="#/history"]');
  await expect.poll(() => rowOrder(tauriPage, [title])).toEqual([title]);
  await tauriPage.evaluate(questPointer(title, 'touch', `
    send(checkbox, 'pointerdown');
    return new Promise(resolve => setTimeout(resolve, 450));
  `));
  expect(await tauriPage.isVisible('.quest-row-dragging')).toBe(false);
  await tauriPage.evaluate(questPointer(title, 'touch', `
    checkbox.dispatchEvent(new MouseEvent('contextmenu', { bubbles: true, cancelable: true, button: 2 }));
    send(checkbox, 'pointerup');
    send(checkbox, 'click');
  `));
  expect(await tauriPage.isVisible(contextMenu)).toBe(false);
  await expect.poll(() => rowOrder(tauriPage, [title])).toEqual([]);
});
