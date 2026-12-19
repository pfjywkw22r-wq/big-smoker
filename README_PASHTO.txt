BIG SMOKE iPhone workflow patch

دا یوازې د iOS Simulator لپاره build جوړوي؛ signed IPA نه دی او په عادي iPhone کې نه نصبېږي.
د iPhone لپاره د نصب وړ IPA/TestFlight نسخه د Apple signing certificates او provisioning
profile ته اړتیا لري (عموماً Apple Developer حساب).

دا فایل په GitHub کې په دې مسیر کې upload کړئ:
.github/workflows/ios-build.yml

یادونه: workflow اوس index.html او څو icon/manifest فایلونه client/ ته کاپي کوي.
که لوبه نور assets، ماډلونه یا غږونه لري، باید هغه هم client/ ته کاپي شي.
