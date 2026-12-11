//! Strings for the fork's cloud speech models (AssemblyAI, xAI Grok), their
//! API key rows, and Mute microphone in other apps. Kept beside the main
//! table so it stays under the source cap.
//!
//! Not yet reviewed by native speakers, like their neighbouring tables.

/// Columns: Polish, Chinese (Simplified), Japanese, German, Spanish, Ukrainian.
#[rustfmt::skip]
pub(super) const TRANSLATIONS: &[(&str, [&str; 6])] = &[
    ("Mute microphone in other apps", ["Wycisz mikrofon w innych aplikacjach", "在其他应用中静音麦克风", "他のアプリのマイクをミュート", "Mikrofon in anderen Apps stummschalten", "Silenciar el micrófono en otras apps", "Вимикати мікрофон в інших застосунках"]),
    ("Use Hex Microphone in your call for reliable muting", ["Aby skutecznie wyciszać mikrofon, wybierz Hex Microphone w aplikacji do rozmów", "在通话中选择 Hex Microphone 以确保静音", "確実にミュートするには通話で Hex Microphone を選択してください", "Für zuverlässiges Stummschalten im Anruf Hex Microphone wählen", "Elige Hex Microphone en la llamada para silenciar el micrófono de forma fiable", "Для надійного вимкнення звуку виберіть Hex Microphone під час виклику"]),
    ("Calls may hear you if macOS can’t reserve the mic", ["Jeśli macOS nie zarezerwuje mikrofonu, rozmówcy mogą Cię słyszeć", "如果 macOS 无法独占麦克风，通话对方可能会听到你说话", "マイクを占有できない場合、通話相手に声が聞こえることがあります", "Ohne exklusiven Mikrofonzugriff kann man dich im Anruf hören", "Si macOS no reserva el micrófono, podrían oírte en la llamada", "Якщо macOS не зарезервує мікрофон, співрозмовники можуть вас чути"]),
    ("AssemblyAI API key", ["Klucz API AssemblyAI", "AssemblyAI API 密钥", "AssemblyAI の API キー", "AssemblyAI-API-Schlüssel", "Clave de API de AssemblyAI", "Ключ API AssemblyAI"]),
    ("xAI Grok API key", ["Klucz API xAI Grok", "xAI Grok API 密钥", "xAI Grok の API キー", "xAI-Grok-API-Schlüssel", "Clave de API de xAI Grok", "Ключ API xAI Grok"]),
    ("Cloud speech-to-text API key for AssemblyAI Streaming v3", ["Klucz API chmurowej transkrypcji mowy dla AssemblyAI Streaming v3", "AssemblyAI Streaming v3 云端语音转文字的 API 密钥", "AssemblyAI Streaming v3 のクラウド音声認識用 API キー", "API-Schlüssel für die Cloud-Spracherkennung AssemblyAI Streaming v3", "Clave de API de voz a texto en la nube para AssemblyAI Streaming v3", "Ключ API хмарного розпізнавання мовлення для AssemblyAI Streaming v3"]),
    ("Cloud speech-to-text API key for xAI Grok STT", ["Klucz API chmurowej transkrypcji mowy dla xAI Grok STT", "xAI Grok STT 云端语音转文字的 API 密钥", "xAI Grok STT のクラウド音声認識用 API キー", "API-Schlüssel für die Cloud-Spracherkennung xAI Grok STT", "Clave de API de voz a texto en la nube para xAI Grok STT", "Ключ API хмарного розпізнавання мовлення для xAI Grok STT"]),
    ("AssemblyAI Streaming v3 cloud speech-to-text (API key required)", ["Chmurowa transkrypcja mowy AssemblyAI Streaming v3 (wymaga klucza API)", "AssemblyAI Streaming v3 云端语音转文字（需要 API 密钥）", "AssemblyAI Streaming v3 のクラウド音声認識（API キーが必要）", "Cloud-Spracherkennung AssemblyAI Streaming v3 (API-Schlüssel nötig)", "Voz a texto en la nube AssemblyAI Streaming v3 (requiere clave de API)", "Хмарне розпізнавання мовлення AssemblyAI Streaming v3 (потрібен ключ API)"]),
    ("xAI Grok voice transcription cloud API (API key required)", ["Chmurowe API transkrypcji głosu xAI Grok (wymaga klucza API)", "xAI Grok 云端语音转写 API（需要 API 密钥）", "xAI Grok のクラウド文字起こし API（API キーが必要）", "Cloud-Transkriptions-API xAI Grok (API-Schlüssel nötig)", "API de transcripción de voz en la nube de xAI Grok (requiere clave de API)", "Хмарний API транскрипції голосу xAI Grok (потрібен ключ API)"]),
    ("Cloud API", ["API w chmurze", "云端 API", "クラウド API", "Cloud-API", "API en la nube", "Хмарний API"]),
    ("API key saved in macOS Keychain", ["Klucz API zapisany w pęku kluczy macOS", "API 密钥已保存在 macOS 钥匙串中", "API キーは macOS のキーチェーンに保存されています", "API-Schlüssel im macOS-Schlüsselbund gespeichert", "Clave de API guardada en el Llavero de macOS", "Ключ API збережено у в’язці ключів macOS"]),
    ("API key saved in owner-only secret storage", ["Klucz API zapisany w prywatnym magazynie sekretów", "API 密钥已保存在仅限所有者访问的安全存储中", "API キーは所有者専用の保管場所に保存されています", "API-Schlüssel in privatem Geheimnisspeicher gespeichert", "Clave de API guardada en un almacén privado", "Ключ API збережено в приватному сховищі секретів"]),
    ("Stored in macOS Keychain, never in settings.json", ["Przechowywany w pęku kluczy macOS, nigdy w settings.json", "保存在 macOS 钥匙串中，绝不写入 settings.json", "macOS のキーチェーンに保存され、settings.json には書き込まれません", "Im macOS-Schlüsselbund gespeichert, nie in settings.json", "Se guarda en el Llavero de macOS, nunca en settings.json", "Зберігається у в’язці ключів macOS, ніколи в settings.json"]),
    ("Stored in an owner-only file, never in settings.json", ["Przechowywany w prywatnym pliku, nigdy w settings.json", "保存在仅限所有者访问的文件中，绝不写入 settings.json", "所有者専用のファイルに保存され、settings.json には書き込まれません", "In einer privaten Datei gespeichert, nie in settings.json", "Se guarda en un archivo privado, nunca en settings.json", "Зберігається в приватному файлі, ніколи в settings.json"]),
    ("Replace saved key…", ["Zastąp zapisany klucz…", "替换已保存的密钥…", "保存済みのキーを置き換え…", "Gespeicherten Schlüssel ersetzen …", "Reemplazar la clave guardada…", "Замінити збережений ключ…"]),
    ("Paste API key…", ["Wklej klucz API…", "粘贴 API 密钥…", "API キーを貼り付け…", "API-Schlüssel einfügen …", "Pega la clave de API…", "Вставте ключ API…"]),
    ("Enter an API key first", ["Najpierw wpisz klucz API", "请先输入 API 密钥", "先に API キーを入力してください", "Gib zuerst einen API-Schlüssel ein", "Introduce primero una clave de API", "Спершу введіть ключ API"]),
    ("Saved in macOS Keychain", ["Zapisano w pęku kluczy macOS", "已保存到 macOS 钥匙串", "macOS のキーチェーンに保存しました", "Im macOS-Schlüsselbund gespeichert", "Guardada en el Llavero de macOS", "Збережено у в’язці ключів macOS"]),
    ("Saved securely", ["Zapisano bezpiecznie", "已安全保存", "安全に保存しました", "Sicher gespeichert", "Guardada de forma segura", "Безпечно збережено"]),
    ("API key cleared", ["Klucz API usunięty", "API 密钥已清除", "API キーを消去しました", "API-Schlüssel entfernt", "Clave de API borrada", "Ключ API видалено"]),
];

#[rustfmt::skip]
pub(super) const FRENCH: &[(&str, &str)] = &[
    ("Mute microphone in other apps", "Couper le micro dans les autres apps"),
    ("Use Hex Microphone in your call for reliable muting", "Pour une coupure fiable, choisissez Hex Microphone dans votre appel"),
    ("Calls may hear you if macOS can’t reserve the mic", "Sans accès exclusif au micro, vos interlocuteurs peuvent vous entendre"),
    ("AssemblyAI API key", "Clé d’API AssemblyAI"),
    ("xAI Grok API key", "Clé d’API xAI Grok"),
    ("Cloud speech-to-text API key for AssemblyAI Streaming v3", "Clé d’API de transcription vocale dans le cloud pour AssemblyAI Streaming v3"),
    ("Cloud speech-to-text API key for xAI Grok STT", "Clé d’API de transcription vocale dans le cloud pour xAI Grok STT"),
    ("AssemblyAI Streaming v3 cloud speech-to-text (API key required)", "Transcription vocale dans le cloud AssemblyAI Streaming v3 (clé d’API requise)"),
    ("xAI Grok voice transcription cloud API (API key required)", "API de transcription vocale xAI Grok dans le cloud (clé d’API requise)"),
    ("Cloud API", "API cloud"),
    ("API key saved in macOS Keychain", "Clé d’API enregistrée dans le trousseau macOS"),
    ("API key saved in owner-only secret storage", "Clé d’API enregistrée dans un stockage privé"),
    ("Stored in macOS Keychain, never in settings.json", "Enregistrée dans le trousseau macOS, jamais dans settings.json"),
    ("Stored in an owner-only file, never in settings.json", "Enregistrée dans un fichier privé, jamais dans settings.json"),
    ("Replace saved key…", "Remplacer la clé enregistrée…"),
    ("Paste API key…", "Coller la clé d’API…"),
    ("Enter an API key first", "Saisissez d’abord une clé d’API"),
    ("Saved in macOS Keychain", "Enregistrée dans le trousseau macOS"),
    ("Saved securely", "Enregistrée en sécurité"),
    ("API key cleared", "Clé d’API effacée"),
];

#[rustfmt::skip]
pub(super) const PORTUGUESE: &[(&str, &str)] = &[
    ("Mute microphone in other apps", "Silenciar o microfone em outros apps"),
    ("Use Hex Microphone in your call for reliable muting", "Para silenciar com segurança, escolha Hex Microphone na chamada"),
    ("Calls may hear you if macOS can’t reserve the mic", "Se o macOS não reservar o microfone, a chamada pode ouvir você"),
    ("AssemblyAI API key", "Chave de API da AssemblyAI"),
    ("xAI Grok API key", "Chave de API do xAI Grok"),
    ("Cloud speech-to-text API key for AssemblyAI Streaming v3", "Chave de API de transcrição de voz na nuvem para AssemblyAI Streaming v3"),
    ("Cloud speech-to-text API key for xAI Grok STT", "Chave de API de transcrição de voz na nuvem para xAI Grok STT"),
    ("AssemblyAI Streaming v3 cloud speech-to-text (API key required)", "Transcrição de voz na nuvem AssemblyAI Streaming v3 (requer chave de API)"),
    ("xAI Grok voice transcription cloud API (API key required)", "API de transcrição de voz na nuvem do xAI Grok (requer chave de API)"),
    ("Cloud API", "API na nuvem"),
    ("API key saved in macOS Keychain", "Chave de API salva nas Chaves do macOS"),
    ("API key saved in owner-only secret storage", "Chave de API salva em armazenamento privado"),
    ("Stored in macOS Keychain, never in settings.json", "Guardada nas Chaves do macOS, nunca no settings.json"),
    ("Stored in an owner-only file, never in settings.json", "Guardada em um arquivo privado, nunca no settings.json"),
    ("Replace saved key…", "Substituir a chave salva…"),
    ("Paste API key…", "Cole a chave de API…"),
    ("Enter an API key first", "Digite uma chave de API primeiro"),
    ("Saved in macOS Keychain", "Salva nas Chaves do macOS"),
    ("Saved securely", "Salva com segurança"),
    ("API key cleared", "Chave de API removida"),
];

#[rustfmt::skip]
pub(super) const RUSSIAN: &[(&str, &str)] = &[
    ("Mute microphone in other apps", "Выключать микрофон в других приложениях"),
    ("Use Hex Microphone in your call for reliable muting", "Для надёжного отключения звука выберите Hex Microphone в приложении для звонков"),
    ("Calls may hear you if macOS can’t reserve the mic", "Если macOS не зарезервирует микрофон, собеседники могут вас услышать"),
    ("AssemblyAI API key", "Ключ API AssemblyAI"),
    ("xAI Grok API key", "Ключ API xAI Grok"),
    ("Cloud speech-to-text API key for AssemblyAI Streaming v3", "Ключ API облачного распознавания речи для AssemblyAI Streaming v3"),
    ("Cloud speech-to-text API key for xAI Grok STT", "Ключ API облачного распознавания речи для xAI Grok STT"),
    ("AssemblyAI Streaming v3 cloud speech-to-text (API key required)", "Облачное распознавание речи AssemblyAI Streaming v3 (нужен ключ API)"),
    ("xAI Grok voice transcription cloud API (API key required)", "Облачный API транскрипции голоса xAI Grok (нужен ключ API)"),
    ("Cloud API", "Облачный API"),
    ("API key saved in macOS Keychain", "Ключ API сохранён в связке ключей macOS"),
    ("API key saved in owner-only secret storage", "Ключ API сохранён в личном хранилище секретов"),
    ("Stored in macOS Keychain, never in settings.json", "Хранится в связке ключей macOS, никогда в settings.json"),
    ("Stored in an owner-only file, never in settings.json", "Хранится в личном файле, никогда в settings.json"),
    ("Replace saved key…", "Заменить сохранённый ключ…"),
    ("Paste API key…", "Вставьте ключ API…"),
    ("Enter an API key first", "Сначала введите ключ API"),
    ("Saved in macOS Keychain", "Сохранено в связке ключей macOS"),
    ("Saved securely", "Надёжно сохранено"),
    ("API key cleared", "Ключ API удалён"),
];

#[rustfmt::skip]
pub(super) const HUNGARIAN: &[(&str, &str)] = &[
    ("Mute microphone in other apps", "Mikrofon némítása más appokban"),
    ("Use Hex Microphone in your call for reliable muting", "A biztos némításhoz válaszd a Hex Microphone bemenetet a hívásban"),
    ("Calls may hear you if macOS can’t reserve the mic", "Ha a macOS nem tudja lefoglalni a mikrofont, hallhatnak a hívásban"),
    ("AssemblyAI API key", "AssemblyAI API-kulcs"),
    ("xAI Grok API key", "xAI Grok API-kulcs"),
    ("Cloud speech-to-text API key for AssemblyAI Streaming v3", "Felhőalapú beszédfelismerés API-kulcsa az AssemblyAI Streaming v3-hoz"),
    ("Cloud speech-to-text API key for xAI Grok STT", "Felhőalapú beszédfelismerés API-kulcsa az xAI Grok STT-hez"),
    ("AssemblyAI Streaming v3 cloud speech-to-text (API key required)", "AssemblyAI Streaming v3 felhőalapú beszédfelismerés (API-kulcs szükséges)"),
    ("xAI Grok voice transcription cloud API (API key required)", "xAI Grok felhőalapú hangátíró API (API-kulcs szükséges)"),
    ("Cloud API", "Felhő-API"),
    ("API key saved in macOS Keychain", "API-kulcs elmentve a macOS kulcskarikájába"),
    ("API key saved in owner-only secret storage", "API-kulcs elmentve a privát titoktárba"),
    ("Stored in macOS Keychain, never in settings.json", "A macOS kulcskarikájában tárolva, soha nem a settings.json-ban"),
    ("Stored in an owner-only file, never in settings.json", "Privát fájlban tárolva, soha nem a settings.json-ban"),
    ("Replace saved key…", "Mentett kulcs cseréje…"),
    ("Paste API key…", "API-kulcs beillesztése…"),
    ("Enter an API key first", "Először adj meg egy API-kulcsot"),
    ("Saved in macOS Keychain", "Elmentve a macOS kulcskarikájába"),
    ("Saved securely", "Biztonságosan elmentve"),
    ("API key cleared", "API-kulcs törölve"),
];

#[rustfmt::skip]
pub(super) const TURKISH: &[(&str, &str)] = &[
    ("Mute microphone in other apps", "Diğer uygulamalarda mikrofonu sessize al"),
    ("Use Hex Microphone in your call for reliable muting", "Güvenilir sessize alma için aramada Hex Microphone’u seçin"),
    ("Calls may hear you if macOS can’t reserve the mic", "macOS mikrofonu ayıramazsa karşı taraf sizi duyabilir"),
    ("AssemblyAI API key", "AssemblyAI API anahtarı"),
    ("xAI Grok API key", "xAI Grok API anahtarı"),
    ("Cloud speech-to-text API key for AssemblyAI Streaming v3", "AssemblyAI Streaming v3 için bulut tabanlı konuşma tanıma API anahtarı"),
    ("Cloud speech-to-text API key for xAI Grok STT", "xAI Grok STT için bulut tabanlı konuşma tanıma API anahtarı"),
    ("AssemblyAI Streaming v3 cloud speech-to-text (API key required)", "AssemblyAI Streaming v3 ile bulutta ses dökümü (API anahtarı gerekir)"),
    ("xAI Grok voice transcription cloud API (API key required)", "xAI Grok bulut API’si ile ses dökümü (API anahtarı gerekir)"),
    ("Cloud API", "Bulut API’si"),
    ("API key saved in macOS Keychain", "API anahtarı macOS Anahtar Zinciri’ne kaydedildi"),
    ("API key saved in owner-only secret storage", "API anahtarı yalnızca size açık korumalı alana kaydedildi"),
    ("Stored in macOS Keychain, never in settings.json", "macOS Anahtar Zinciri’nde saklanır, settings.json’a yazılmaz"),
    ("Stored in an owner-only file, never in settings.json", "Yalnızca size açık bir dosyada saklanır, settings.json’a yazılmaz"),
    ("Replace saved key…", "Kayıtlı anahtarı değiştir…"),
    ("Paste API key…", "API anahtarını yapıştır…"),
    ("Enter an API key first", "Önce bir API anahtarı girin"),
    ("Saved in macOS Keychain", "macOS Anahtar Zinciri’ne kaydedildi"),
    ("Saved securely", "Güvenli bir şekilde kaydedildi"),
    ("API key cleared", "API anahtarı silindi"),
];
