# animori-data

Репозиторий данных для [AniMori](https://github.com/foulnike/Animori).
GitHub Actions собирает и публикует наборы данных, которые приложение загружает без авторизации.

## Доступность Kodik

Отдельный процесс [kodik-index](.github/workflows/kodik.yml) запускается вручную или каждые два часа на 23-й минуте. Для запуска нужен секрет репозитория `KODIK_TOKEN` с доступом к обеим аниме-выгрузкам и API. До публикации проверьте условия распространения производных данных. Процесс выпускает только `kodik-v1.json` в отдельном предварительном релизе `kodik-v1`, сохраняя latest за датасетом имён.

Для локальной сборки задайте переменную окружения `KODIK_TOKEN` и выполните `node scripts/build-kodik.mjs` под Node 22+. Ключ не передаётся параметром командной строки. Путь вывода задаёт `KODIK_DIR` (по умолчанию текущий каталог). Для проверки скачанных дампов задайте `KODIK_LOCAL=1` и положите туда `anime.json` и `anime-serial.json`. Изменения после выгрузки всё равно загружаются через API.

Первый запуск, флаг `--full`, потеря кэша или возраст полной сборки от суток означают пересборку из двух выгрузок. Иначе используется `kodik-state.json` из кэша Actions. Сборщик объединяет изменения по ID материала с перекрытием в час, полная сборка также удаляет исчезнувшие записи. В состояние попадают номера, время и счётчики. Ключ, адреса видео и исходные дампы в кэш не записываются.

## Назначение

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
