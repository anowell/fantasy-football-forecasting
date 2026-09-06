import { expect, test } from '@playwright/test';
import { fixture, mock, players } from './fixture';

function history() {
  const state = fixture();
  const schedule = ['brc', 'fox', 'owl', 'ram', 'ram', 'owl', 'fox', 'brc', 'brc', 'fox'];
  for (let index = 0; index < 10; index++) {
    const player = {
      ...players[index % players.length],
      id: `history-${index}`,
      name: `History ${index + 1} ${players[index % players.length].name}`,
    };
    state.players[player.id] = player;
    state.draft.push({ pick: index + 1, player_id: player.id, team_id: schedule[index] });
    state.rosters.push({
      player_id: player.id,
      team_id: schedule[index],
      slot: null,
      source: 'draft',
      acquired_at: 1788652800,
      draft_pick: index + 1,
    });
  }
  return state;
}

test('history browses reversed and empty rounds while locked, then enables editing', async ({
  page,
}) => {
  await mock(page, history());
  await page.goto('/draft');
  await expect(page.getByRole('heading', { name: 'Draft history', exact: true })).toBeVisible();
  await expect(
    page.getByRole('button', { name: 'Remove player at pick 1', exact: true }),
  ).toBeDisabled();
  await page.getByRole('button', { name: 'Next draft round', exact: true }).click();
  await expect(page.getByRole('article', { name: 'Draft pick 5', exact: true })).toContainText(
    'Rams',
  );
  await expect(page.getByRole('article', { name: 'Draft pick 8', exact: true })).toContainText(
    'Brew Crew',
  );
  await page.getByRole('combobox', { name: 'Draft history round', exact: true }).selectOption('3');
  await expect(
    page.getByRole('button', { name: 'Add player at pick 11', exact: true }),
  ).toBeDisabled();
  await page.getByRole('button', { name: 'Unlock draft editing', exact: true }).click();
  await expect(
    page.getByRole('button', { name: 'Add player at pick 11', exact: true }),
  ).toBeEnabled();
  await page.getByRole('button', { name: 'Expand history', exact: true }).click();
  await expect(page.getByRole('button', { name: 'Collapse history', exact: true })).toHaveAttribute(
    'aria-expanded',
    'true',
  );
});

test('history fuzzy picker fills a hole; moving swaps or leaves an empty source', async ({
  page,
}) => {
  const initial = history();
  initial.config.draft_locked = false;
  const h = await mock(page, initial);
  await page.goto('/draft');
  await page.getByRole('button', { name: 'Remove player at pick 2', exact: true }).click();
  await expect.poll(() => h.snapshot.draft.find((pick) => pick.pick === 2)).toBeUndefined();
  expect(h.snapshot.draft.find((pick) => pick.pick === 3)?.player_id).toBe('history-2');
  await page.getByRole('button', { name: 'Add player at pick 2', exact: true }).click();
  const dialog = page.getByRole('dialog', { name: 'Add player at pick 2', exact: true });
  await expect(dialog).toBeVisible();
  await dialog
    .getByRole('textbox', { name: 'Find draft player', exact: true })
    .fill('drk patriots qb');
  await expect(
    dialog.getByRole('button', { name: 'Select Drake Maye', exact: true }),
  ).toBeVisible();
  await expect(dialog.getByRole('button', { name: 'Select Josh Allen', exact: true })).toHaveCount(
    0,
  );
  await dialog.getByRole('textbox', { name: 'Find draft player', exact: true }).press('Enter');
  await expect.poll(() => h.snapshot.draft.find((pick) => pick.pick === 2)?.player_id).toBe('maye');
  await page.getByRole('button', { name: 'Move pick 2', exact: true }).click();
  await page.getByRole('combobox', { name: 'Destination round', exact: true }).selectOption('2');
  await page.getByRole('button', { name: 'Swap with pick 7', exact: true }).click();
  await expect.poll(() => h.snapshot.draft.find((pick) => pick.pick === 7)?.player_id).toBe('maye');
  expect(h.snapshot.draft.find((pick) => pick.pick === 2)?.player_id).toBe('history-6');
  await page.getByRole('button', { name: 'Move pick 7', exact: true }).click();
  await page.getByRole('combobox', { name: 'Destination round', exact: true }).selectOption('3');
  await page.getByRole('button', { name: 'Move to pick 12', exact: true }).click();
  await expect
    .poll(() => h.snapshot.draft.find((pick) => pick.pick === 12)?.player_id)
    .toBe('maye');
  expect(h.snapshot.draft.some((pick) => pick.pick === 7)).toBe(false);
  expect(h.snapshot.rosters.find((entry) => entry.player_id === 'maye')).toMatchObject({
    team_id: 'ram',
    draft_pick: 12,
  });
  await page.getByRole('button', { name: 'Add player at pick 11', exact: true }).click();
  await page.getByRole('textbox', { name: 'Find draft player', exact: true }).press('Escape');
  await expect(page.getByRole('dialog')).toHaveCount(0);
});

test('slot insertion and deletion cross a snake boundary while preserving later ownership', async ({
  page,
}) => {
  const initial = history();
  initial.config.draft_locked = false;
  const later = initial.rosters.find((entry) => entry.player_id === 'history-4')!;
  later.team_id = 'brc';
  later.source = 'trade';
  later.draft_pick = null;
  later.acquired_at++;
  const h = await mock(page, initial);
  await page.goto('/draft');
  await page
    .getByRole('combobox', { name: 'Slot actions for pick 4', exact: true })
    .selectOption('insert');
  await expect.poll(() => h.snapshot.draft.find((pick) => pick.pick === 4)).toBeUndefined();
  await page.getByRole('button', { name: 'Next draft round', exact: true }).click();
  await expect(page.getByRole('article', { name: 'Draft pick 5', exact: true })).toContainText(
    'History 4 JaMarr Chase',
  );
  expect(h.snapshot.draft.find((pick) => pick.pick === 6)).toMatchObject({
    player_id: 'history-4',
    team_id: 'owl',
  });
  expect(h.snapshot.rosters.find((entry) => entry.player_id === 'history-4')).toEqual(later);
  await page.getByRole('button', { name: 'Previous draft round', exact: true }).click();
  await page
    .getByRole('combobox', { name: 'Slot actions for pick 4', exact: true })
    .selectOption('remove');
  await expect
    .poll(() => h.snapshot.draft.find((pick) => pick.pick === 4)?.player_id)
    .toBe('history-3');
  expect(h.snapshot.draft.find((pick) => pick.pick === 5)?.player_id).toBe('history-4');
  expect(h.snapshot.rosters.find((entry) => entry.player_id === 'history-4')).toEqual(later);
});
