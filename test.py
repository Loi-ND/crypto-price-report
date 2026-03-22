from datetime import datetime
import pytz

tz = pytz.timezone("Asia/Ho_Chi_Minh")
time_update = datetime.now(tz)
time_update_utc = time_update.astimezone(pytz.UTC)

print(time_update, time_update_utc)