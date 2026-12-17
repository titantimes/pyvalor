import asyncio
import aiohttp
from db import Connection
from network import Async
from .task import Task
import time
import datetime
import sys
from dotenv import load_dotenv
import json
import math
import os
from urllib.parse import quote
from log import logger

load_dotenv()
api_key = os.environ["API_KEY"]

TIME_TRIALS = frozenset((
    "Abyssal Aerobatics", "Autumnal Athletics", "Black Road Runaround",
    "Bremmyn Bustle", "Citadel Sweep", "Dash Across the Dunes",
    "Fast-Paced Pilgrimage", "Hazardous Hike", "Hyloch Hustle",
    "Lexdale Lumber", "Llevigar Leg Day", "Mistwood March",
    "Passing Past Pirates", "Rush Around the Ruins", "Sky-High Soar",
    "South Canyon Competition", "Stygian Sprint", "Swampyard Scramble",
    "Volcanic Venture",
))

class PlayerStatsTask(Task):
    idx = {'uuid': 0, 'firstjoin': 1, 'Decrepit Sewers': 2, 'Infested Pit': 3, 'Lost Sanctuary': 4, 'Underworld Crypt': 5, 
               'Sand-Swept Tomb': 6, 'Ice Barrows': 7, 'Undergrowth Ruins': 8, "Galleon's Graveyard": 9, 'Fallen Factory': 10, 
               'Eldritch Outlook': 11,'Corrupted Decrepit Sewers': 12, 'Corrupted Infested Pit': 13, 'Corrupted Lost Sanctuary': 14, 
               'Corrupted Underworld Crypt': 15, 'Corrupted Sand-Swept Tomb': 16, 'Corrupted Ice Barrows': 17, 'Corrupted Undergrowth Ruins': 18, 
               'itemsIdentified': 19, 'chestsFound': 20, 'blocksWalked': 21, 'logins': 22, 'playtime': 23, 'alchemism': 24, 'armouring': 25, 
               'combat': 26, 'cooking': 27, 'farming': 28, 'fishing': 29, 'jeweling': 30, 'mining': 31, 'scribing': 32, 'tailoring': 33, 
               'weaponsmithing': 34, 'woodcutting': 35, 'woodworking': 36, 'Nest of the Grootslangs': 37, 'The Canyon Colossus': 38, 
               "mobsKilled": 39, "deaths": 40, "guild": 41, "Orphion's Nexus of Light": 42, "guild_rank": 43, "The Nameless Anomaly": 44, 
               "Corrupted Galleon's Graveyard": 45, "Timelost Sanctum": 46, "lastjoin": 47,
               "The Wartorn Palace": 48, "supportRank": 49, "worldEvents": 50}
    
    global_stats_threshold = {"g_mobsKilled": 2500, "g_chestsFound": 20, "g_totalLevel": 3}

    #Thresholds for un-privating
    delta_smoothing_threshold = {
        "g_completedQuests": 100,
        "g_wars": 200,
        "c_playtime": 500,
        "g_Nest of the Grootslangs": 50,
        "g_The Canyon Colossus": 50,
        "g_Orphion's Nexus of Light": 50,
        "g_The Nameless Anomaly": 50,
        "g_The Wartorn Palace": 50,
    }
    
    warsmooththresh = 50

    delta_nowr = {
        "c_logins", "c_playtime", "c_deaths", "c_discoveries",
                "g_totalLevel", "g_mobsKilled", "g_chestsFound", "g_completedQuests",
        "g_kills", "g_deaths", 
        "g_Decrepit Sewers", "g_Infested Pit", "g_Lost Sanctuary", "g_Underworld Crypt",
        "g_Sand-Swept Tomb", "g_Ice Barrows", "g_Undergrowth Ruins", "g_Galleon's Graveyard",
        "g_Fallen Factory", "g_Eldritch Outlook", "g_Corrupted Decrepit Sewers", 
        "g_Corrupted Infested Pit", "g_Corrupted Lost Sanctuary", "g_Corrupted Underworld Crypt",
        "g_Corrupted Sand-Swept Tomb", "g_Corrupted Ice Barrows", "g_Corrupted Undergrowth Ruins",
        "g_Corrupted Galleon's Graveyard", "g_Timelost Sanctum",
        "c_alchemism", "c_armouring", "c_cooking", "c_farming", "c_fishing", 
        "c_jeweling", "c_mining", "c_scribing", "c_tailoring", "c_weaponsmithing", 
        "c_woodcutting", "c_woodworking",
    }
    
    def __init__(self, start_after, sleep):
        super().__init__(start_after, sleep)
        
    def stop(self):
        self.finished = True
        self.continuous_task.cancel()

    def null_or_value(x): 
        if type(x) == type(None): return 0
        return x

    @staticmethod
    def sql_escape(value):
        if value is None:
            return "None"
        return str(value).replace("'", "''")

    @staticmethod
    def guild_key(value):
        value = str(value or "").strip().casefold()
        return None if value in {"", "none", "null"} else value

    @staticmethod
    def timeTrialStatements(stats):
        globaldata = stats.get("globalData")
        if not isinstance(globaldata, dict) or "timeTrials" not in globaldata:
            return []
        trials = globaldata["timeTrials"]
        if not isinstance(trials, dict) or not isinstance(trials.get("list"), dict):
            raise ValueError("Invalid account-wide time trial data")

        uuid = stats["uuid"]
        records = []
        for name, result in trials["list"].items():
            if (
                not isinstance(name, str) or not name or len(name) > 128
                or not isinstance(result, dict)
                or type(result.get("bestTime")) is not int or result["bestTime"] <= 0
                or type(result.get("medals")) is not int or not 1 <= result["medals"] <= 4
            ):
                raise ValueError(f"Invalid time trial record for {name!r}")
            records.extend((uuid, name, result["bestTime"], result["medals"]))

        statements = [("DELETE FROM time_trial_records WHERE uuid = %s", (uuid,))]
        if records:
            placeholders = ",".join(["(%s, %s, %s, %s)"] * (len(records) // 4))
            statements.append((
                "INSERT INTO time_trial_records (uuid, trial_name, best_time, medals) VALUES " + placeholders,
                records,
            ))
        statements.append(("DELETE FROM time_trial_totals WHERE uuid = %s", (uuid,)))
        if set(trials["list"]) == TIME_TRIALS:
            total = sum(result["bestTime"] for result in trials["list"].values())
            statements.append((
                "INSERT INTO time_trial_totals (uuid, total_time, trial_count) VALUES (%s, %s, %s)",
                (uuid, total, len(trials["list"])),
            ))
        return statements

    @staticmethod
    async def playerinG(guild, uuid):
        response = await Async.get(f"https://api.wynncraft.com/v3/guild/{quote(guild, safe='')}")
        if not isinstance(response, dict) or PlayerStatsTask.guild_key(response.get("name")) != PlayerStatsTask.guild_key(guild):
            return None
        members = response.get("members")
        if not isinstance(members, dict) or type(members.get("total")) is not int:
            return None
        member_uuids = []
        for rank_members in members.values():
            if not isinstance(rank_members, dict):
                continue
            for member in rank_members.values():
                if not isinstance(member, dict) or not isinstance(member.get("uuid"), str) or not member["uuid"]:
                    return None
                member_uuids.append(member["uuid"].replace("-", "").casefold())
        if len(member_uuids) != members["total"] or len(set(member_uuids)) != len(member_uuids):
            return None
        return uuid.replace("-", "").casefold() in member_uuids

    @staticmethod
    async def memchangeyn(uuid, old_guild, guild, source):
        try:
            if source == "player":
                if PlayerStatsTask.guild_key(old_guild):
                    if await PlayerStatsTask.playerinG(old_guild, uuid) is not False:
                        raise ValueError("previous guild roster does not confirm departure")
                if PlayerStatsTask.guild_key(guild):
                    if await PlayerStatsTask.playerinG(guild, uuid) is not True:
                        raise ValueError("new guild roster does not confirm membership")
            else:
                response = await Async.get(f"https://api.wynncraft.com/v3/player/{uuid}?fullResult")
                if not isinstance(response, dict) or response.get("uuid", "").replace("-", "").casefold() != uuid.replace("-", "").casefold():
                    raise ValueError("player response does not match UUID")
                if "guild" not in response:
                    raise ValueError("player response has no membership field")
                membership = response["guild"]
                if membership is not None and (not isinstance(membership, dict) or not PlayerStatsTask.guild_key(membership.get("name"))):
                    raise ValueError("player response has invalid membership")
                observed_guild = membership["name"] if membership else None
                if PlayerStatsTask.guild_key(observed_guild) != PlayerStatsTask.guild_key(guild):
                    raise ValueError("player response disagrees with guild roster")
        except Exception as error:
            logger.warning("GUILD MEMBERSHIP deferred %s -> %s for %s (%s): %s", old_guild, guild, uuid, source, error)
            return False
        return True

    @staticmethod
    def normalise_raid_name(raid_name: str) -> str:
        return "The Wartorn Palace" if raid_name == "unknown" else raid_name #while wtp is called unknwon in the api 

    async def get_uuid(player: str):
        if "-" in player: return False
        exist = Connection.execute(f"SELECT * FROM uuid_name WHERE name='{player}' LIMIT 1")
        if not exist:
            mojang_data = await Async.get(f"https://api.mojang.com/users/profiles/minecraft/{player}")
            if mojang_data is None or not "id" in mojang_data:
                return False
            
            uuid = mojang_data["id"]
            uuid36 = uuid[:8]+'-'+uuid[8:12]+'-'+uuid[12:16]+'-'+uuid[16:20]+'-'+uuid[20:]
            Connection.execute(f"INSERT INTO uuid_name VALUES ('{uuid36}', '{player}')")
        else:
            return exist[0][0]
        return uuid36

    @staticmethod
    def profession_level_to_xp(level):
        # "profesisons_level_to_xp(5.5) is not the same at level 5 and 50% of the way to level 6" type of situation
        assert isinstance(level, int), "Level needs to be an int (msg Andrew for xp percent calculations)"
        return math.floor(369.525*math.exp(0.108856*level))
    
    @staticmethod
    def lvl_pct_to_xp(level, xpPercent):
        xp_to_curr = PlayerStatsTask.profession_level_to_xp(level)
        xp_to_next = PlayerStatsTask.profession_level_to_xp(level + 1)
        curr_xp = xpPercent * (xp_to_next - xp_to_curr) + xp_to_curr

        return curr_xp

    @staticmethod
    def get_last_delta_timestamp(uuid, feat_name):
        try:
            result = Connection.execute(
                "SELECT MAX(time) FROM player_delta_record WHERE uuid = %s AND label = %s", 
                prep_values=[uuid, feat_name]
            )
            if result and result[0][0]:
                return result[0][0]
            else:
                return time.time() - (90 * 24 * 3600)
        except Exception as e:
            logger.warning(f"Error getting last delta timestamp for {uuid}, {feat_name}: {e}")
            return time.time() - (90 * 24 * 3600)

    @staticmethod
    def get_last_war_delta_timestamp(uuid, character_id):
        try:
            result = Connection.execute(
                "SELECT MAX(time) FROM delta_warcounts WHERE uuid = %s AND character_id = %s", 
                prep_values=[uuid, character_id]
            )
            if result and result[0][0]:
                return result[0][0]
            else:
                return time.time() - (90 * 24 * 3600)
        except Exception as e:
            logger.warning(f"Error getting last war delta timestamp for {uuid}, {character_id}: {e}")
            return time.time() - (90 * 24 * 3600)

    @staticmethod
    def get_last_graid_delta_timestamp(uuid, raid_type):
        try:
            result = Connection.execute(
                "SELECT MAX(time) FROM delta_graids WHERE uuid = %s AND raid_type = %s", 
                prep_values=[uuid, raid_type]
            )
            if result and result[0][0]:
                return result[0][0]
            else:
                return time.time() - (90 * 24 * 3600)
        except Exception as e:
            logger.warning(f"Error getting last graid delta timestamp for {uuid}, {raid_type}: {e}")
            return time.time() - (90 * 24 * 3600)

    @staticmethod
    def create_smoothed_deltas(uuid, guild, feat_name, delta_val, now, last_timestamp):
        if delta_val <= 0 or now <= last_timestamp:
            return []
        
        time_span_seconds = now - last_timestamp
        time_span_days = time_span_seconds / (24 * 3600)
        
        if time_span_days < 1:
            return []
        
        num_days = min(int(time_span_days), 90)
        daily_delta = delta_val / num_days
        
        smoothed_deltas = []
        for i in range(num_days):
            timestamp = last_timestamp + (i + 1) * (time_span_seconds / num_days)
            smoothed_deltas.append((uuid, guild, timestamp, feat_name, daily_delta))
        
        return smoothed_deltas

    @staticmethod
    def create_smoothed_war_deltas(uuid, character_id, cl_type, war_delta, now, last_timestamp):
        if war_delta <= 0 or now <= last_timestamp:
            return []
        
        time_span_seconds = now - last_timestamp
        time_span_days = time_span_seconds / (24 * 3600)
        
        if time_span_days < 1:
            return []
        
        num_days = min(int(time_span_days), 90) #3mo max, idk could go longer but idt itll matter
        daily_war_delta = war_delta / num_days
        
        smoothed_war_deltas = []
        for i in range(num_days):
            ts = last_timestamp + (i + 1) * (time_span_seconds / num_days)
            smoothed_war_deltas.append((uuid, character_id, ts, daily_war_delta, cl_type))
        
        return smoothed_war_deltas

    @staticmethod
    def create_smoothed_graid_deltas(uuid, guild, raid_type, graid_delta, now, last_timestamp):
        if graid_delta <= 0 or now <= last_timestamp:
            return []
        
        time_span_seconds = now - last_timestamp
        time_span_days = time_span_seconds / (24 * 3600)
        
        if time_span_days < 1:
            return []
        
        num_days = min(int(time_span_days), 90)
        daily_graid_delta = graid_delta / num_days
        
        smoothed_graid_deltas = []
        for i in range(num_days):
            ts = last_timestamp + (i + 1) * (time_span_seconds / num_days)
            smoothed_graid_deltas.append((uuid, guild, ts, raid_type, daily_graid_delta))
        
        return smoothed_graid_deltas

    @staticmethod
    def append_player_global_stats_feature(feature_list, now, uuid, guild, kv_dict, old_global_stats, update_player_global_stats, deltas_player_global_stats, prefix="g", only_greater=False):
        old_player_global_stats = old_global_stats.get(uuid) if isinstance(old_global_stats, dict) else None
        for feat in feature_list:
            feat_name = f"{prefix}_{feat}"
            if feat_name in PlayerStatsTask.delta_nowr:
                continue

            new_val = kv_dict.get(feat, 0)
            old_val = old_player_global_stats.get(feat_name) if old_player_global_stats else None
            if only_greater and (new_val is None or (old_val is not None and new_val <= old_val)):
                continue
            delta_val = new_val - old_val if old_val is not None else 0
            update_player_global_stats.append((uuid, feat_name, new_val))
            
            if delta_val > 0 and feat_name not in PlayerStatsTask.delta_nowr:
                if not feat_name in PlayerStatsTask.global_stats_threshold or delta_val >= PlayerStatsTask.global_stats_threshold[feat_name]:
                    if feat_name in PlayerStatsTask.delta_smoothing_threshold and delta_val >= PlayerStatsTask.delta_smoothing_threshold[feat_name]:
                        logger.info(f"Large delta detected for {uuid} {feat_name}: {delta_val}, applying smoothing")
                        last_timestamp = PlayerStatsTask.get_last_delta_timestamp(uuid, feat_name)
                        smoothed_deltas = PlayerStatsTask.create_smoothed_deltas(uuid, guild, feat_name, delta_val, now, last_timestamp)
                        deltas_player_global_stats.extend(smoothed_deltas)
                    else:
                        deltas_player_global_stats.append((uuid, guild, now, feat_name, delta_val))
        
    @staticmethod 
    def append_player_global_stats(stats, old_global_data, update_player_global_stats, deltas_player_global_stats, include_character_stats=True, only_present=False, only_greater=False):
        if not isinstance(stats, dict):
            stats = {}
        if old_global_data is None:
            old_global_data = {}

        global_data = stats.get("globalData", {}) or {}
        global_data_features = ["wars", "totalLevel", "mobsKilled", "chestsFound", "completedQuests"]
        dungeons_list = (global_data.get("dungeons", {}) or {}).get("list", {})
        raids_list = (global_data.get("raids", {}) or {}).get("list", {})
        pvp_data = global_data.get("pvp", {}) or {}
        global_data_dungeons_features = list(dungeons_list.keys()) if isinstance(dungeons_list, dict) else []
        if isinstance(raids_list, dict):
            raids_list = {PlayerStatsTask.normalise_raid_name(k): v for k, v in raids_list.items()}
        global_data_raids_features = list(raids_list.keys()) if isinstance(raids_list, dict) else []
        global_data_pvp_features = ["kills", "deaths"]
        if only_present:
            global_data_features = [feature for feature in global_data_features if feature in global_data]
            global_data_pvp_features = [feature for feature in global_data_pvp_features if feature in pvp_data]
        now = time.time()

        uuid = stats.get("uuid", "unknown")
        guild = (stats.get("guild") or {}).get("name") or "None"

        try:
            PlayerStatsTask.append_player_global_stats_feature(global_data_features, now, uuid, guild, global_data, old_global_data, update_player_global_stats, deltas_player_global_stats, only_greater=only_greater)
            PlayerStatsTask.append_player_global_stats_feature(global_data_dungeons_features, now, uuid, guild, dungeons_list, old_global_data, update_player_global_stats, deltas_player_global_stats, only_greater=only_greater)
            PlayerStatsTask.append_player_global_stats_feature(global_data_raids_features, now, uuid, guild, raids_list, old_global_data, update_player_global_stats, deltas_player_global_stats, only_greater=only_greater)
            PlayerStatsTask.append_player_global_stats_feature(global_data_pvp_features, now, uuid, guild, pvp_data, old_global_data, update_player_global_stats, deltas_player_global_stats, only_greater=only_greater)
        except Exception as e:
            logger.exception(e)

        if not include_character_stats:
            return

        # Sum character-exclusive stats to get new global stats (handle missing characters)
        characters = stats.get("characters", {}) if isinstance(stats, dict) else {}
        character_uuids = list(characters.keys()) if isinstance(characters, dict) else []
        character_features = ["playtime", "logins", "deaths", "discoveries"]

        character_stats = {"professions": {}}

        for character_uuid in character_uuids:
            character_data = stats.get("characters") or {}
            for character_feature in character_features:
                character_stats[character_feature] = character_stats.get(character_feature, 0) + PlayerStatsTask.null_or_value(character_data.get(character_feature))

            professions = character_data.get("professions", {}) or {}
            for profession, character_prof_data in professions.items():
                if character_prof_data is None:
                    continue
                character_prof_xp = PlayerStatsTask.lvl_pct_to_xp(character_prof_data.get("level", 1), PlayerStatsTask.null_or_value(character_prof_data.get("xpPercent")) / 100)
                character_stats["professions"][profession] = character_stats["professions"].get(profession, 0) + character_prof_xp

        try:
            PlayerStatsTask.append_player_global_stats_feature(character_features, now, uuid, guild, character_stats, old_global_data, update_player_global_stats, deltas_player_global_stats, "c")
            PlayerStatsTask.append_player_global_stats_feature(list(character_stats["professions"].keys()), now, uuid, guild, character_stats["professions"], old_global_data, update_player_global_stats, deltas_player_global_stats, "c")
        except Exception:
            logger.exception("Error appending character-based global stats for %s", uuid)
        
    @staticmethod
    def append_guild_raid_stats(uuid, guild, old_guild, prev_graidcounts, global_data, inserts_graid_update, inserts_graid_deltas, only_present=False, only_greater=False):
        graids = ((global_data.get("guildRaids", {}) or {}).get("list", {}) or {})
        if not isinstance(graids, dict):
            return

        raid_columns = {
            "The Canyon Colossus": "tcc",
            "Orphion's Nexus of Light": "onol",
            "Nest of the Grootslangs": "notg",
            "The Nameless Anomaly": "tna",
            "The Wartorn Palace": "twp",
        }
        if only_present and not any(raid_name in graids for raid_name in raid_columns):
            return

        previous = prev_graidcounts.get(uuid, {})
        if only_present and old_guild is None:
            old_guild = previous.get("guild")

        normalised_graids = {PlayerStatsTask.normalise_raid_name(name): value for name, value in graids.items()}
        raid_update_row = [uuid]
        has_new_raid_data = False

        for raid_name in raid_columns:
            has_current_value = raid_name in normalised_graids
            old_raid_count = PlayerStatsTask.null_or_value(previous.get(raid_name, 0))
            if only_present and not has_current_value:
                raid_update_row.append(old_raid_count)
                continue

            raid_count = PlayerStatsTask.null_or_value(normalised_graids.get(raid_name, 0))
            if raid_name in previous:
                if only_greater and raid_count <= old_raid_count:
                    raid_update_row.append(old_raid_count)
                    continue
                if raid_count != old_raid_count:
                    raid_delta = raid_count - old_raid_count
                    curr_time = time.time()
                    has_new_raid_data = True

                    if raid_delta > 0:
                        if raid_delta >= PlayerStatsTask.warsmooththresh:
                            last_timestamp = PlayerStatsTask.get_last_graid_delta_timestamp(uuid, raid_name)
                            smoothed_graid_deltas = PlayerStatsTask.create_smoothed_graid_deltas(uuid, guild, raid_name, raid_delta, curr_time, last_timestamp)
                            inserts_graid_deltas.extend(smoothed_graid_deltas)
                        else:
                            inserts_graid_deltas.append((uuid, guild, curr_time, raid_name, raid_delta))
                    else:
                        logger.warning(f"graid count decreased for {uuid} {raid_name}: {old_raid_count} -> {raid_count}, updating cumu without delta")
                    raid_update_row.append(raid_count)
                else:
                    raid_update_row.append(raid_count)
            else:
                if raid_count > 0:
                    has_new_raid_data = True
                raid_update_row.append(raid_count)

        if has_new_raid_data or guild != old_guild:
            raid_update_row.append(guild)
            inserts_graid_update.append(tuple(raid_update_row))

    @staticmethod
    async def track_player(player, old_membership, prev_warcounts, prev_graidcounts, old_global_data, inserts_war_update, inserts_war_deltas, inserts_graid_update, inserts_graid_deltas, inserts_guild_log, inserts, uuid_name, update_player_global_stats, deltas_player_global_stats) -> bool:
        uri = f"https://api.wynncraft.com/v3/player/{player}?fullResult"
        try:
            stats = await Async.get(uri)
            if isinstance(stats, dict) and stats.get("code") == 300 and stats.get("error") == "MultipleObjectsReturned":
                objects = stats.get("objects") or {}
                if isinstance(objects, dict) and objects:
                    prefuuid = None
                    for probscorrectuuid, candidate_obj in objects.items():
                        if not isinstance(candidate_obj, dict):
                            continue
                        if candidate_obj.get("supportRank") is not None:
                            prefuuid = probscorrectuuid
                            break

                    if prefuuid is None:
                        prefuuid = next(iter(objects.keys()))

                    if isinstance(prefuuid, str) and "-" not in prefuuid and len(prefuuid) == 32:
                        prefuuid = prefuuid[:8] + '-' + prefuuid[8:12] + '-' + prefuuid[12:16] + '-' + prefuuid[16:20] + '-' + prefuuid[20:]

                    logger.info(f"PLAYER STATS multiple objects for {player}; retrying by uuid {prefuuid}")
                    uri = f"https://api.wynncraft.com/v3/player/{prefuuid}?fullResult"
                    stats = await Async.get(uri)

            first_key = [*stats][0]
            if "storedName" in stats[first_key]: # there are multiple players so select the first any with a rank
                rank_order = dict(enumerate([None, "vip", "vipplus", "hero", "champion"]))
                players_sorted_by_rank = sorted([*stats], key=lambda x: rank_order.get(x, -1), reverse=True) 
                player = players_sorted_by_rank[0]
                uri = f"https://api.wynncraft.com/v3/player/{player}?fullResult"
                stats = await Async.get(uri)
        except:
            uuid = await PlayerStatsTask.get_uuid(player)
            
            try:
                uri = f"https://api.wynncraft.com/v3/player/{uuid}?fullResult"
                stats = await Async.get(uri)
            except:
                logger.warn(f"PLAYER STATS uuid and name don't work: {player}")
                return False

        row = [0]*len(PlayerStatsTask.idx)
        if not stats or not "uuid" in stats:
            return False

        uuid = stats["uuid"]
        row[PlayerStatsTask.idx["uuid"]] = uuid
        row[PlayerStatsTask.idx["supportRank"]] = stats.get("supportRank")
        player = stats["username"] # make sure player becomes username

        guild_data = stats.get("guild")
        guild = guild_data.get("name") if isinstance(guild_data, dict) else None
        guild_rank = guild_data.get("rank") if isinstance(guild_data, dict) else None
        current_membership = Connection.execute(
            "SELECT guild, guild_rank FROM player_stats WHERE uuid = %s",
            prep_values=[uuid],
        )
        old_guild, old_rank = current_membership[0] if current_membership else old_membership.get(uuid, [None, None])

        if not current_membership and uuid not in old_membership:
            latest_guild_log = Connection.execute(
                "SELECT joined FROM guild_join_log WHERE uuid = %s ORDER BY date DESC LIMIT 1",
                prep_values=[uuid],
            )
            if latest_guild_log:
                old_guild = latest_guild_log[0][0]

        if old_guild == "None":
            old_guild = None

        if "guild" not in stats or (guild_data is not None and (not isinstance(guild_data, dict) or not PlayerStatsTask.guild_key(guild))):
            guild, guild_rank = old_guild, old_rank

        if PlayerStatsTask.guild_key(guild) != PlayerStatsTask.guild_key(old_guild):
            if not await PlayerStatsTask.memchangeyn(uuid, old_guild, guild, "player"):
                guild, guild_rank = old_guild, old_rank
            latest_membership = Connection.execute(
                "SELECT guild, guild_rank FROM player_stats WHERE uuid = %s",
                prep_values=[uuid],
            )
            if latest_membership:
                latest_guild, latest_rank = latest_membership[0]
                if PlayerStatsTask.guild_key(latest_guild) != PlayerStatsTask.guild_key(old_guild):
                    guild, guild_rank = latest_guild, latest_rank
                old_guild, old_rank = latest_guild, latest_rank

        guild_log_row = None
        if PlayerStatsTask.guild_key(guild) != PlayerStatsTask.guild_key(old_guild):
            guild_log_row = (uuid, str(old_guild), str(old_rank), str(guild), int(time.time()))

        stats = {**stats, "guild": {"name": guild, "rank": guild_rank} if PlayerStatsTask.guild_key(guild) else None}
        row[PlayerStatsTask.idx["guild"]] = str(guild)
        row[PlayerStatsTask.idx["guild_rank"]] = str(guild_rank)

        if "lastJoin" in stats:
            try:
                row[PlayerStatsTask.idx["lastjoin"]] = datetime.datetime.fromisoformat(stats["lastJoin"][:-1]).timestamp()
            except Exception:
                row[PlayerStatsTask.idx["lastjoin"]] = 0
        else:
            row[PlayerStatsTask.idx["lastjoin"]] = 0

        if "firstJoin" in stats:
            try:
                row[PlayerStatsTask.idx["firstjoin"]] = datetime.datetime.fromisoformat(stats["firstJoin"][:-1]).timestamp()
            except Exception:
                row[PlayerStatsTask.idx["firstjoin"]] = 0
        else:
            row[PlayerStatsTask.idx["firstjoin"]] = 0

        try:
            PlayerStatsTask.append_player_global_stats(stats, old_global_data, update_player_global_stats, deltas_player_global_stats)
        except Exception as e:
            logger.exception(e)

        character_data = stats.get("characters") or {}
        for cl_name in character_data:
            cl = character_data[cl_name]
            cl_type = cl["type"]

            warcount = PlayerStatsTask.null_or_value(cl.get("wars", 0))
            if warcount > 0:  # did you know there are 1.5 million classes registered but only 30k have a warcount of 1 or more
                if uuid in prev_warcounts and cl_name in prev_warcounts[uuid]:
                    old_warcount = prev_warcounts[uuid][cl_name]
                    # if war count hasn't changed don't update a thing
                    if warcount != old_warcount:
                        war_delta = warcount - old_warcount
                        curr_time = time.time()
                        
                        if war_delta >= PlayerStatsTask.warsmooththresh:
                            last_timestamp = PlayerStatsTask.get_last_war_delta_timestamp(uuid, cl_name)
                            smoothed_war_deltas = PlayerStatsTask.create_smoothed_war_deltas(uuid, cl_name, cl_type, war_delta, curr_time, last_timestamp)
                            if smoothed_war_deltas:
                                inserts_war_deltas.extend(smoothed_war_deltas)
                            else:
                                inserts_war_deltas.append((uuid, cl_name, curr_time, war_delta, cl_type))
                        else:
                            inserts_war_deltas.append((uuid, cl_name, curr_time, war_delta, cl_type))
                        
                        inserts_war_update.append((uuid, cl_name, warcount, cl_type))
                else:
                    inserts_war_deltas.append((uuid, cl_name, time.time(), warcount, cl_type))
                    inserts_war_update.append((uuid, cl_name, warcount, cl_type))

            dungeons = cl.get("dungeons", {}) or {}
            dungeons_list = dungeons.get("list", {}) or {}
            if dungeons_list:
                for dung, dung_count in dungeons_list.items():
                    if dung in PlayerStatsTask.idx:
                        row[PlayerStatsTask.idx[dung]] += dung_count

            raids = cl.get("raids", {}) or {}
            raids_list = raids.get("list", {}) or {}
            if raids_list:
                for raid, raid_count in raids_list.items():
                    normalised_raid = PlayerStatsTask.normalise_raid_name(raid)
                    if normalised_raid in PlayerStatsTask.idx:
                        row[PlayerStatsTask.idx[normalised_raid]] += raid_count

            row[PlayerStatsTask.idx["itemsIdentified"]] += PlayerStatsTask.null_or_value(cl.get("itemsIdentified", 0))
            row[PlayerStatsTask.idx["mobsKilled"]] += PlayerStatsTask.null_or_value(cl.get("mobsKilled", 0))
            row[PlayerStatsTask.idx["chestsFound"]] += PlayerStatsTask.null_or_value(cl.get("chestsFound", 0))
            row[PlayerStatsTask.idx["blocksWalked"]] += PlayerStatsTask.null_or_value(cl.get("blocksWalked", 0))
            row[PlayerStatsTask.idx["logins"]] += PlayerStatsTask.null_or_value(cl.get("logins", 0))
            row[PlayerStatsTask.idx["deaths"]] += PlayerStatsTask.null_or_value(cl.get("deaths", 0))
            row[PlayerStatsTask.idx["worldEvents"]] += PlayerStatsTask.null_or_value(cl.get("worldEvents", 0))
            row[PlayerStatsTask.idx["playtime"]] += PlayerStatsTask.null_or_value(cl.get("playtime", 0))
            # row[idx["combat"]] += cl["level"] todo combat lvl is gone
            
            if not cl.get("professions"): 
                continue

            for prof in cl.get("professions"):
                if not "xpPercent" in cl["professions"][prof]: continue
                if not prof in PlayerStatsTask.idx: 
                    logger.warn(f"PLAYER STATS cannot find prof {prof} player {player}")
                    continue

                xp = cl["professions"][prof]["xpPercent"]
                row[PlayerStatsTask.idx[prof]] += cl["professions"][prof]["level"] + (xp if xp else 0)/100
        
        global_data = stats.get("globalData", {}) or {}
        PlayerStatsTask.append_guild_raid_stats(
            uuid,
            guild,
            old_guild,
            prev_graidcounts,
            global_data,
            inserts_graid_update,
            inserts_graid_deltas,
        )
        
        statements = [("REPLACE INTO player_stats VALUES (" + ",".join(["%s"] * len(row)) + ")", row)]
        if guild_log_row is not None:
            statements.append(("INSERT INTO guild_join_log VALUES (%s, %s, %s, %s, %s)", guild_log_row))
        Connection.execute_transaction(statements)
        try:
            trialstatements = PlayerStatsTask.timeTrialStatements(stats)
            if trialstatements:
                Connection.execute_transaction(trialstatements)
        except (ValueError, KeyError):
            logger.exception("Invalid time trial data for %s; retaining previous records", uuid)
        except Exception:
            logger.exception("Failed to update time trial records for %s", uuid)
        uuid_name.append((uuid, player))
        return True

    @staticmethod
    async def track_guild_roster(roster_members, fetched_guilds):
        fetched_guilds = {guild for guild in fetched_guilds if isinstance(guild, str) and guild}
        if not fetched_guilds and not roster_members:
            return 0

        members_by_uuid = {}
        conflicting_uuids = set()
        for guild, guild_rank, member_name, member_data in roster_members:
            if guild not in fetched_guilds:
                continue
            if not isinstance(member_data, dict):
                fetched_guilds.discard(guild)
                continue
            uuid = member_data.get("uuid")
            username = member_data.get("legacyName") or member_name
            if not uuid or not username:
                fetched_guilds.discard(guild)
                continue
            if uuid in members_by_uuid and members_by_uuid[uuid][0] != guild:
                conflicting_uuids.add(uuid)
            members_by_uuid[uuid] = (guild, guild_rank, username, member_data)
        members_by_uuid = {
            uuid: member for uuid, member in members_by_uuid.items()
            if member[0] in fetched_guilds and uuid not in conflicting_uuids
        }

        fetched_guild_list = list(fetched_guilds)
        prior_memberships = []
        for offset in range(0, len(fetched_guild_list), 500):
            guild_batch = fetched_guild_list[offset:offset + 500]
            placeholders = ",".join(["%s"] * len(guild_batch))
            prior_memberships.extend(Connection.execute(
                f"SELECT uuid, guild, guild_rank FROM player_stats WHERE guild IN ({placeholders})",
                prep_values=guild_batch,
            ))
        prior_memberships_by_uuid = {uuid: (guild, guild_rank) for uuid, guild, guild_rank in prior_memberships}

        if members_by_uuid:
            _, old_membership, _, prev_graidcounts, old_global_data = await PlayerStatsTask.get_stats_track_references(
                needs_player_list=False,
                force_player_list=list(members_by_uuid),
            )
        else:
            old_membership, prev_graidcounts, old_global_data = {}, {}, {}

        proposed_changes = {}
        for uuid, (guild, _, _, _) in members_by_uuid.items():
            old_guild = old_membership.get(uuid, [prev_graidcounts.get(uuid, {}).get("guild"), None])[0]
            if PlayerStatsTask.guild_key(old_guild) != PlayerStatsTask.guild_key(guild):
                if uuid in old_membership or PlayerStatsTask.guild_key(old_guild):
                    key = (uuid, PlayerStatsTask.guild_key(old_guild), PlayerStatsTask.guild_key(guild))
                    proposed_changes[key] = (old_guild, guild)
        for uuid, (guild, _) in prior_memberships_by_uuid.items():
            if uuid not in members_by_uuid and uuid not in conflicting_uuids:
                proposed_changes[(uuid, PlayerStatsTask.guild_key(guild), None)] = (guild, None)

        confirmed_changes = {}
        for key, (old_guild, guild) in proposed_changes.items():
            confirmed_changes[key] = await PlayerStatsTask.memchangeyn(key[0], old_guild, guild, "roster")

        if proposed_changes:
            refreshed_memberships = {}
            membership_uuids = list(set(members_by_uuid) | set(prior_memberships_by_uuid))
            for offset in range(0, len(membership_uuids), 500):
                uuid_batch = membership_uuids[offset:offset + 500]
                placeholders = ",".join(["%s"] * len(uuid_batch))
                rows = Connection.execute(
                    f"SELECT uuid, guild, guild_rank FROM player_stats WHERE uuid IN ({placeholders})",
                    prep_values=uuid_batch,
                )
                refreshed_memberships.update({uuid: (guild, rank) for uuid, guild, rank in rows})
            old_membership = refreshed_memberships
            guild_keys = {PlayerStatsTask.guild_key(guild) for guild in fetched_guilds}
            prior_memberships_by_uuid = {
                uuid: membership for uuid, membership in refreshed_memberships.items()
                if PlayerStatsTask.guild_key(membership[0]) in guild_keys
            }

        inserts_war_update, inserts_war_deltas, inserts_graid_update, inserts_graid_deltas, inserts_guild_log, inserts, uuid_name, update_player_global_stats, deltas_player_global_stats = PlayerStatsTask.get_empty_stats_track_buffers()

        membership_updates = {}
        for uuid, (guild, guild_rank, username, member_data) in members_by_uuid.items():
            old_guild, old_rank = old_membership.get(uuid, [None, None])
            if uuid not in old_membership:
                old_guild = prev_graidcounts.get(uuid, {}).get("guild")
            if PlayerStatsTask.guild_key(old_guild) != PlayerStatsTask.guild_key(guild):
                if uuid in old_membership or PlayerStatsTask.guild_key(old_guild):
                    key = (uuid, PlayerStatsTask.guild_key(old_guild), PlayerStatsTask.guild_key(guild))
                    if not confirmed_changes.get(key):
                        continue
            membership_updates.setdefault((guild, guild_rank), []).append(uuid)
            global_data = member_data.get("globalData")
            if not isinstance(global_data, dict):
                global_data = {}

            stats = {
                "uuid": uuid,
                "username": username,
                "guild": {"name": guild, "rank": guild_rank},
                "globalData": global_data,
            }
            PlayerStatsTask.append_player_global_stats(
                stats,
                old_global_data,
                update_player_global_stats,
                deltas_player_global_stats,
                include_character_stats=False,
                only_present=True,
                only_greater=True,
            )

            if PlayerStatsTask.guild_key(old_guild) != PlayerStatsTask.guild_key(guild):
                inserts_guild_log.append(
                    f"('{uuid}', '{PlayerStatsTask.sql_escape(old_guild)}', '{PlayerStatsTask.sql_escape(old_rank)}', '{PlayerStatsTask.sql_escape(guild)}', {int(time.time())})"
                )

            PlayerStatsTask.append_guild_raid_stats(
                uuid,
                guild,
                old_guild,
                prev_graidcounts,
                global_data,
                inserts_graid_update,
                inserts_graid_deltas,
                only_present=True,
                only_greater=True,
            )
            uuid_name.append((uuid, username))

        possible_departures = [
            (uuid, guild, guild_rank)
            for uuid, (guild, guild_rank) in prior_memberships_by_uuid.items()
            if uuid not in members_by_uuid and uuid not in conflicting_uuids
        ]
        departed_members = []
        for uuid, old_guild, old_rank in possible_departures:
            if confirmed_changes.get((uuid, PlayerStatsTask.guild_key(old_guild), None)):
                departed_members.append((uuid, old_guild, old_rank))
        for uuid, old_guild, old_rank in departed_members:
            inserts_guild_log.append(
                f"('{uuid}', '{PlayerStatsTask.sql_escape(old_guild)}', '{PlayerStatsTask.sql_escape(old_rank)}', 'None', {int(time.time())})"
            )

        departed_by_guild = {}
        for uuid, guild, _ in departed_members:
            departed_by_guild.setdefault(guild, []).append(uuid)

        membership_queries = []
        for guild, uuids in departed_by_guild.items():
            for offset in range(0, len(uuids), 500):
                uuid_batch = uuids[offset:offset + 500]
                quoted_uuids = ",".join(f"'{PlayerStatsTask.sql_escape(uuid)}'" for uuid in uuid_batch)
                quoted_guild = PlayerStatsTask.sql_escape(guild)
                membership_queries.append(
                    f"UPDATE player_stats SET guild = 'None', guild_rank = 'None' WHERE guild = '{quoted_guild}' AND uuid IN ({quoted_uuids})"
                )
                membership_queries.append(
                    f"UPDATE cumu_graids SET guild = 'None' WHERE guild = '{quoted_guild}' AND uuid IN ({quoted_uuids})"
                )

        for (guild, guild_rank), uuids in membership_updates.items():
            quoted_guild = PlayerStatsTask.sql_escape(guild)
            quoted_rank = PlayerStatsTask.sql_escape(guild_rank)
            for offset in range(0, len(uuids), 500):
                uuid_batch = uuids[offset:offset + 500]
                quoted_uuids = ",".join(f"'{PlayerStatsTask.sql_escape(uuid)}'" for uuid in uuid_batch)
                membership_rows = []
                for uuid in uuid_batch:
                    values = ["0"] * len(PlayerStatsTask.idx)
                    values[PlayerStatsTask.idx["uuid"]] = f"'{PlayerStatsTask.sql_escape(uuid)}'"
                    values[PlayerStatsTask.idx["guild"]] = f"'{quoted_guild}'"
                    values[PlayerStatsTask.idx["guild_rank"]] = f"'{quoted_rank}'"
                    values[PlayerStatsTask.idx["supportRank"]] = "NULL"
                    membership_rows.append("(" + ",".join(values) + ")")
                membership_queries.append(
                    f"INSERT INTO player_stats VALUES {','.join(membership_rows)} "
                    "ON DUPLICATE KEY UPDATE guild = VALUES(guild), guild_rank = VALUES(guild_rank)"
                )
                membership_queries.append(
                    f"UPDATE cumu_graids SET guild = '{quoted_guild}' WHERE uuid IN ({quoted_uuids})"
                )

        if inserts_guild_log:
            membership_queries.append("INSERT INTO guild_join_log VALUES " + ",".join(inserts_guild_log))

        if membership_queries:
            Connection.execute_transaction([(query, ()) for query in membership_queries])
            inserts_guild_log.clear()

        PlayerStatsTask.write_results_to_db(
            inserts_war_update,
            inserts_war_deltas,
            inserts_graid_update,
            inserts_graid_deltas,
            inserts_guild_log,
            inserts,
            uuid_name,
            update_player_global_stats,
            deltas_player_global_stats,
            seed_names_only=True,
        )
        return len(members_by_uuid) + len(departed_members)

    @staticmethod
    async def get_stats_track_references(needs_player_list=True, force_player_list=[]):
        if needs_player_list:
            online_all = await Async.get("https://api.wynncraft.com/v3/player")
        else: 
            online_all = {}
        online_all = {name for name in online_all.get("players", [])}
        online_all = online_all | set(force_player_list)

        already_uuid = [x for x in online_all if '-' in x]
        online_all = online_all - set(already_uuid)

        queued_players = [] # is this used? [x[0] for x in Connection.execute("SELECT uuid FROM player_stats_queue")]
        search_players = list(online_all | set(queued_players) | set(already_uuid))[::-1]

        # search_players_clause = '(' + ','.join(f'"{name}"' for name in online_all) + ')'
        search_players_clause = '(' + ('%s,'*len(online_all))[:-1] + ')'
        # search_uuids_clause = '(' + ','.join(f'"{uuid}"' for uuid in queued_players) + ')'
        search_uuids_clause = '(' + ('%s,'*len(queued_players))[:-1] + ')'

        existing_player_uuids = []
        if online_all:
            existing_player_uuids = [x[0] for x in 
                Connection.execute(f"SELECT uuid FROM uuid_name WHERE name IN {search_players_clause}" + \
                                (f" OR uuid IN {search_uuids_clause}" if queued_players else ""), prep_values=list(online_all) + queued_players)]
        
        existing_player_uuids.extend(already_uuid)
        # existing_uuids_clause = '(' + ','.join(f'"{uuid}"' for uuid in existing_player_uuids) + ')'
        existing_uuids_clause = '(' + ("%s,"*len(existing_player_uuids))[:-1] + ')'
        # search_players = [x[0] for x in Connection.execute("SELECT * FROM `player_stats` ORDER BY playtime DESC LIMIT 10000;")][5000:]

        old_membership = {}
        res = Connection.execute(f"SELECT uuid, guild, guild_rank FROM `player_stats` WHERE uuid IN {existing_uuids_clause}",
                                prep_values=existing_player_uuids)
        for uuid, guild, guild_rank in res:
            old_membership[uuid] = [guild, guild_rank]

        res = Connection.execute(f"SELECT uuid, character_id, time, warcount FROM cumu_warcounts WHERE uuid IN {existing_uuids_clause}",
                                prep_values=existing_player_uuids)
        prev_warcounts = {}
        for uuid, character_id, _, warcount in res:
            if not uuid in prev_warcounts:
                prev_warcounts[uuid] = {}
            prev_warcounts[uuid][character_id] = warcount
        
        res = Connection.execute(f"SELECT uuid, time, tcc, onol, notg, tna, twp, guild FROM cumu_graids WHERE uuid IN {existing_uuids_clause}",
                                prep_values=existing_player_uuids)
        prev_graidcounts = {}
        for uuid, _, tcc, onol, notg, tna, twp, guild in res:
            prev_graidcounts[uuid] = {"The Canyon Colossus": tcc, "Orphion's Nexus of Light": onol, "Nest of the Grootslangs": notg, "The Nameless Anomaly": tna, "The Wartorn Palace": twp, "guild": guild}
        
        res = Connection.execute(f"SELECT uuid, label, value FROM player_global_stats WHERE uuid IN {existing_uuids_clause}",
                                prep_values=existing_player_uuids)
        old_global_data = {}
        for uuid, label, value in res:
            if not uuid in old_global_data:
                old_global_data[uuid] = {}
            
            old_global_data[uuid][label] = value

        return search_players, old_membership, prev_warcounts, prev_graidcounts, old_global_data

    @staticmethod
    def get_empty_stats_track_buffers():
        inserts_war_update = []
        inserts_war_deltas = []
        inserts_graid_update = []
        inserts_graid_deltas = []
        inserts_guild_log = []
        inserts = []
        uuid_name = []
        update_player_global_stats = []
        deltas_player_global_stats = []

        return inserts_war_update, inserts_war_deltas, inserts_graid_update, inserts_graid_deltas, inserts_guild_log, inserts, uuid_name, update_player_global_stats, deltas_player_global_stats

    @staticmethod
    def write_results_to_db(inserts_war_update, inserts_war_deltas, inserts_graid_update, inserts_graid_deltas, inserts_guild_log, inserts, uuid_name, update_player_global_stats, deltas_player_global_stats, seed_names_only=False):
        if not (inserts_war_update or inserts_war_deltas or inserts_graid_update or inserts_graid_deltas or inserts_guild_log or inserts or uuid_name or update_player_global_stats or deltas_player_global_stats):
            return

        curr_time = time.time()

        if inserts_war_update:
            try:
                query_wars_update  = "REPLACE INTO cumu_warcounts VALUES " + ','.join(f"(\'{uuid}\',\'{character_id}\', {curr_time}, {warcount}, \'{cl_type}\')" 
                                                                                        for uuid, character_id, warcount, cl_type in inserts_war_update)
                Connection.execute(query_wars_update)
            except Exception as e:
                logger.error(f"write_results_to_db: war update failed: {e}")

        if inserts_war_deltas:
            try:
                query_wars_delta  = "INSERT INTO delta_warcounts VALUES " + ','.join(f"('{uuid}','{character_id}', {ts}, {wardiff}, '{cl_type}')" 
                                                            for uuid, character_id, ts, wardiff, cl_type in inserts_war_deltas)
                Connection.execute(query_wars_delta)
            except Exception as e:
                logger.error(f"write_results_to_db: war delta failed: {e}")

        if inserts_graid_update:
            try:
                query_graids_update  = "REPLACE INTO cumu_graids VALUES " + ','.join(f"(\'{uuid}\', {curr_time}, {tcc}, {onol}, {notg}, {tna}, {twp}, \'{PlayerStatsTask.sql_escape(guild)}\')" 
                                                                                        for uuid, tcc, onol, notg, tna, twp, guild in inserts_graid_update)
                Connection.execute(query_graids_update)
            except Exception as e:
                logger.error(f"write_results_to_db: graid update failed: {e}")

        if inserts_graid_deltas:
            try:
                query_graids_delta  = "INSERT INTO delta_graids VALUES " + ','.join(f"(\'{uuid}\', {ts}, " + '"'+raid_type+'"' + f", {graiddiff}, \'{PlayerStatsTask.sql_escape(guild)}\')" 
                                                            for uuid, guild, ts, raid_type, graiddiff in inserts_graid_deltas)
                Connection.execute(query_graids_delta)
            except Exception as e:
                logger.error(f"write_results_to_db: graid delta failed: {e}")

        if update_player_global_stats:
            try:
                query_global_update  = "REPLACE INTO player_global_stats VALUES " + ',\n'.join(f"(\'{uuid}\'," + '"'+feat_name+'"'+f", {value})" 
                                                            for uuid, feat_name, value in update_player_global_stats)
                Connection.execute(query_global_update)
            except Exception as e:
                logger.error(f"write_results_to_db: global stats update failed: {e}")

        if deltas_player_global_stats:
            try:
                query_global_delta = "INSERT INTO player_delta_record (uuid, guild, time, label, delta) VALUES " + ",".join(["(%s, %s, %s, %s, %s)"] * len(deltas_player_global_stats))
                delta_values = [value for row in deltas_player_global_stats for value in row]
                Connection.execute(query_global_delta, prep_values=delta_values, fetchall=False)
            except Exception as e:
                logger.error(f"write_results_to_db: global delta failed: {e}")

        if uuid_name:
            uuid_name = list(dict(uuid_name).items())
            placeholders = ",".join(["%s"] * len(uuid_name))
            old_names = Connection.execute(
                f"SELECT uuid, name FROM uuid_name WHERE uuid IN ({placeholders})",
                prep_values=[uuid for uuid, _ in uuid_name],
            )
            old_names_dict = {uuid: old for uuid, old in old_names} # believe me, this way is still faster than tmp table join
            if seed_names_only:
                uuid_name = [(uuid, name) for uuid, name in uuid_name if uuid not in old_names_dict]
            uuid_name_history_update = []
            for uuid, name in uuid_name:
                if uuid in old_names_dict and old_names_dict[uuid].casefold() != name.casefold():
                    uuid_name_history_update.append((uuid, old_names_dict[uuid], name, curr_time))
            name_statements = []
            if uuid_name_history_update:
                name_statements.append((
                    "INSERT INTO uuid_name_history VALUES " + ",".join(["(%s, %s, %s, %s)"] * len(uuid_name_history_update)),
                    [value for history_row in uuid_name_history_update for value in history_row],
                ))
            if uuid_name:
                name_command = "INSERT IGNORE" if seed_names_only else "REPLACE"
                name_statements.append((
                    name_command + " INTO uuid_name VALUES " + ",".join(["(%s, %s)"] * len(uuid_name)),
                    [value for name_row in uuid_name for value in name_row],
                ))
            if name_statements:
                Connection.execute_transaction(name_statements)

        if inserts:
            query_stats = "REPLACE INTO player_stats VALUES " + ','.join(f"('{x[0]}', {str(x[1])}, {','.join(map(str, x[2:]))})" for x in inserts)
            Connection.execute(query_stats)
            
        if inserts_guild_log:
            query_guild_log = "INSERT INTO guild_join_log VALUES " + ','.join(inserts_guild_log)
            Connection.execute(query_guild_log)

    def run(self):
        self.finished = False
        
        async def player_stats_task():
            await asyncio.sleep(self.start_after)

            while not self.finished:
                logger.info("PLAYER STATS TRACK START")
                start = time.time()

                inserts_war_update, inserts_war_deltas, inserts_graid_update, inserts_graid_deltas, inserts_guild_log, inserts, uuid_name, update_player_global_stats, deltas_player_global_stats = PlayerStatsTask.get_empty_stats_track_buffers()
                search_players, old_membership, prev_warcounts, prev_graidcounts, old_global_data = await PlayerStatsTask.get_stats_track_references()

                cnt = 0
                player_idx = 0

                while player_idx < len(search_players):
                    try:
                        player = search_players[player_idx]
                        player_inserts_war_update, player_inserts_war_deltas, player_inserts_graid_update, player_inserts_graid_deltas, player_inserts_guild_log, player_inserts, player_uuid_name, player_update_player_global_stats, player_deltas_player_global_stats = PlayerStatsTask.get_empty_stats_track_buffers()

                        await PlayerStatsTask.track_player(
                            player,
                            old_membership,
                            prev_warcounts,
                            prev_graidcounts,
                            old_global_data,
                            player_inserts_war_update,
                            player_inserts_war_deltas,
                            player_inserts_graid_update,
                            player_inserts_graid_deltas,
                            player_inserts_guild_log,
                            player_inserts,
                            player_uuid_name,
                            player_update_player_global_stats,
                            player_deltas_player_global_stats,
                        )

                        inserts_war_update.extend(player_inserts_war_update)
                        inserts_war_deltas.extend(player_inserts_war_deltas)
                        inserts_graid_update.extend(player_inserts_graid_update)
                        inserts_graid_deltas.extend(player_inserts_graid_deltas)
                        inserts_guild_log.extend(player_inserts_guild_log)
                        inserts.extend(player_inserts)
                        uuid_name.extend(player_uuid_name)
                        update_player_global_stats.extend(player_update_player_global_stats)
                        deltas_player_global_stats.extend(player_deltas_player_global_stats)
                        cnt += 1

                        if (cnt % 10 == 0 or player_idx == len(search_players)-1):
                            PlayerStatsTask.write_results_to_db(inserts_war_update, inserts_war_deltas, inserts_graid_update, inserts_graid_deltas, inserts_guild_log, inserts, uuid_name, update_player_global_stats, deltas_player_global_stats)
                            inserts_war_update, inserts_war_deltas, inserts_graid_update, inserts_graid_deltas, inserts_guild_log, inserts, uuid_name, update_player_global_stats, deltas_player_global_stats = PlayerStatsTask.get_empty_stats_track_buffers()

                        await asyncio.sleep(0.6)

                    except Exception as e:
                        logger.info(f"PLAYER STATS TASK ERROR")
                        logger.exception(e)
                        print(f"PLAYER IS {search_players[player_idx]}")
                    
                    player_idx += 1

                end = time.time()
                logger.info("PLAYER STATS TASK"+f" {end-start}s")
                Connection.execute("DELETE FROM player_stats_queue") 
                
                await asyncio.sleep(self.sleep)
        
            logger.info("PlayerStatsTask finished")

        self.continuous_task = asyncio.get_event_loop().create_task(self.continuously(player_stats_task))
