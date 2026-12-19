# animori-data

Репозиторий данных для [AniMori](https://github.com/foulnike/Animori).
GitHub Actions собирает и публикует наборы данных, которые приложение загружает без авторизации.

## Доступность Kodik

[kodik-v1.json](https://github.com/foulnike/animori-data/releases/download/kodik-v1/kodik-v1.json) содержит версию формата, время сборки в миллисекундах Unix и отсортированные ID Shikimori. Отсутствие ID требует проверки через API.

[kodik-index](.github/workflows/kodik.yml) запускается вручную и по расписанию каждые два часа в HH:23 UTC с 00:23. Нужен секрет `KODIK_TOKEN`. Изменения загружаются через `/list` с перекрытием в час. Раз в сутки или при потере кэша Actions выполняется полная сборка из выгрузок фильмов и сериалов.

[Предварительный релиз kodik-v1](https://github.com/foulnike/animori-data/releases/tag/kodik-v1) обновляется на месте. Описание формируется из файла индекса. Канал latest остаётся за названиями.

Локально — Node.js 22+, переменная `KODIK_TOKEN`, команда `node scripts/build-kodik.mjs`. Флаг `--full` запускает полную сборку. `KODIK_DIR` задаёт рабочий каталог. При `KODIK_LOCAL=1` используются местные `anime.json` и `anime-serial.json`. Для получения изменений нужен API.

## Датасет названий

Репозиторий предоставляет:

- русские названия и основные сведения об аниме;
- соответствия идентификаторов MyAnimeList и AniList;
- `index.json` с метаданными выпуска, контрольными суммами и ссылками на файлы.

Файлы последнего выпуска доступны по постоянным адресам:

```text
https://github.com/foulnike/animori-data/releases/latest/download/index.json
https://github.com/foulnike/animori-data/releases/latest/download/titles-anime.json.gz
https://github.com/foulnike/animori-data/releases/latest/download/map-mal-anilist.json.gz
```

Сборка и публикация выполняются workflow `build-names.yml`. Выпуски хранятся в
[GitHub Releases](https://github.com/foulnike/animori-data/releases).

## Лицензия

[CC0-1.0](LICENSE).

## Связь с разработчиком

Почта: foulnike@protonmail.com — вопросы и предложения.
Ошибки можно сообщить через [Issues](https://github.com/foulnike/animori-data/issues).
