-- New and old submitters write template. Derive the cache for both of them.
-- Leave older rows NULL so an upgrade does not rewrite retained history.
alter table transfer_load_runs add column source_root text collate "C";
create function transfer_load_set_source_root() returns trigger language plpgsql as $root$
begin
    new.source_root := new.template::json->>'source_path';
    return new;
end;
$root$;
create trigger transfer_load_source_root
    before insert or update of template, source_root on transfer_load_runs
    for each row execute function transfer_load_set_source_root();
