//+------------------------------------------------------------------+
//| Market Pulse AI - MT5 economic calendar exporter (service)        |
//| Writes MetaQuotes' calendar (actual / forecast / previous /       |
//| impact) to <Common>\Files\mp_calendar.json every minute so the    |
//| Python bridge can score real data surprises and policy rates.     |
//| Install: copy to MQL5\Services, compile in MetaEditor, then in    |
//| the Navigator right-click Services > Add service > Start.         |
//+------------------------------------------------------------------+
#property service
#property copyright "Market Pulse AI"
#property version   "1.00"

input int LookbackDays   = 21;
input int LookaheadDays  = 8;
input int RefreshSeconds = 60;

string Esc(string s)
  {
   StringReplace(s, "\\", "\\\\");
   StringReplace(s, "\"", "\\\"");
   return s;
  }

string Num(long v)
  {
   if(v == LONG_MIN) return "null";
   return DoubleToString(v / 1000000.0, 6);
  }

void Export()
  {
   MqlCalendarValue vals[];
   datetime now = TimeTradeServer();
   if(CalendarValueHistory(vals, now - LookbackDays * 86400, now + LookaheadDays * 86400) <= 0)
     {
      Print("Calendar unavailable: ", GetLastError());
      return;
     }
   int h = FileOpen("mp_calendar.tmp", FILE_WRITE | FILE_TXT | FILE_ANSI | FILE_COMMON);
   if(h == INVALID_HANDLE) { Print("FileOpen failed: ", GetLastError()); return; }
   FileWriteString(h, "{\"generated\":" + IntegerToString((long)now) + ",\"tz\":\"server\",\"events\":[");
   bool first = true;
   for(int i = 0; i < ArraySize(vals); i++)
     {
      MqlCalendarEvent ev;
      if(!CalendarEventById(vals[i].event_id, ev)) continue;
      if(ev.importance == CALENDAR_IMPORTANCE_NONE) continue;
      MqlCalendarCountry co;
      if(!CalendarCountryById(ev.country_id, co)) continue;
      string row = StringFormat("{\"id\":%I64u,\"event_id\":%I64u,\"name\":\"%s\",\"currency\":\"%s\",\"importance\":%d,\"time\":%I64d,"
                                "\"actual\":%s,\"forecast\":%s,\"previous\":%s,\"impact\":%d,\"unit\":%d,\"multiplier\":%d,\"digits\":%d}",
                                vals[i].id, vals[i].event_id, Esc(ev.name), co.currency, (int)ev.importance, (long)vals[i].time,
                                Num(vals[i].actual_value), Num(vals[i].forecast_value), Num(vals[i].prev_value),
                                (int)vals[i].impact_type, (int)ev.unit, (int)ev.multiplier, (int)ev.digits);
      FileWriteString(h, (first ? "" : ",") + row);
      first = false;
     }
   FileWriteString(h, "]}");
   FileClose(h);
   FileMove("mp_calendar.tmp", FILE_COMMON, "mp_calendar.json", FILE_COMMON | FILE_REWRITE);
  }

void OnStart()
  {
   while(!IsStopped())
     {
      Export();
      for(int i = 0; i < RefreshSeconds * 10 && !IsStopped(); i++) Sleep(100);
     }
  }
