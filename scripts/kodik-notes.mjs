import { createHash } from 'node:crypto'
import { readFile } from 'node:fs/promises'

const bytes = await readFile(process.argv[2] ?? 'kodik-v1.json')
const { version, builtAt, ids } = JSON.parse(bytes)
if (
  version !== 1 ||
  !Number.isSafeInteger(builtAt) ||
  !Array.isArray(ids) ||
  ids.length < 5000 ||
  !ids.every((id, i) => Number.isSafeInteger(id) && id > 0 && (!i || id > ids[i - 1]))
) {
  throw new Error('Invalid kodik-v1.json')
}

const digest = createHash('sha256').update(bytes).digest('hex')
console.log([
  'Индекс доступности аниме на Kodik для AniMori.',
  '',
  '- Сборка: ' + new Date(builtAt).toISOString(),
  '- Уникальных ID Shikimori: ' + ids.length,
  '- Размер: ' + bytes.length + ' байт',
  '- SHA-256: `' + digest + '`',
  '',
  'Источник — выгрузки аниме-фильмов и сериалов Kodik с изменениями из API.',
  '',
  '[Скачать kodik-v1.json](https://github.com/foulnike/animori-data/releases/download/kodik-v1/kodik-v1.json)',
].join('\n'))
