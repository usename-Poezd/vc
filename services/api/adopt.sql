-- Только для первого перехода со стенда до Goose: таблицы тогда создавал
-- администратор PostgreSQL. От его имени передаём права, не копируя данные.
SELECT to_regclass('public.goose_db_version') IS NULL
   AND to_regclass('public.meetings') IS NOT NULL
   AND to_regrole('asr') IS NOT NULL AND to_regrole('ai') IS NOT NULL AS legacy
\gset
\if :legacy
    REVOKE ALL ON DATABASE :"DBNAME" FROM asr, ai;
    REVOKE ALL ON public.meetings, public.transcript_segments, public.reports FROM asr, ai;
    DROP ROLE asr, ai;
    ALTER TABLE public.meetings OWNER TO api_migrator;
    ALTER TABLE public.transcript_segments OWNER TO api_migrator;
    ALTER TABLE public.reports OWNER TO api_migrator;
\endif
