#pragma once
// csv_writer.h — CSV output for probe snapshots and compaction events

#include <cinttypes>
#include <cstdio>
#include <string>
#include <vector>

#include "rocksdb/options.h"

#include "monitor.h"
#include "listener.h"

inline void WriteProbeCSV(const std::string& path,
                          const std::vector<ProbeSnapshot>& snaps) {
  FILE* f = fopen(path.c_str(), "w");
  if (!f) { perror("fopen probe.csv"); return; }
  fprintf(f, "relative_us,data_hit,data_miss,delta_hit,delta_miss,hit_rate,"
             "user_hit,user_miss,user_delta_hit,user_delta_miss,user_hit_rate,"
             "ops,lat_avg_us,lat_p50_us,lat_p99_us,lat_p999_us,lat_max_us,"
             "write_ops,write_lat_avg_us,write_lat_p99_us,"
             "read_errors,write_errors,dropped_requests,"
             "warm_block_delta,total_block_delta,"
             "pending_bytes,"
             "read_amp_bytes_delta,io_delay_ns_delta,"
              "db_mutex_ns,db_cond_wait_ns,get_output_files_ns,"
              "block_decompress_ns,write_wal_ns,write_delay_ns\n");
  for (auto& s : snaps) {
    double rate = (s.delta_hit + s.delta_miss) > 0
        ? (double)s.delta_hit / (s.delta_hit + s.delta_miss) * 100.0
        : 0.0;
    double user_rate = (s.user_delta_hit + s.user_delta_miss) > 0
        ? (double)s.user_delta_hit / (s.user_delta_hit + s.user_delta_miss) * 100.0
        : 0.0;
    fprintf(f, "%llu,%llu,%llu,%llu,%llu,%.2f,"
               "%llu,%llu,%llu,%llu,%.2f,"
               "%llu,%.1f,%.0f,%.0f,%.0f,%.0f,"
               "%llu,%.1f,%.0f,"
               "%llu,%llu,"
               "%llu,%llu,%llu,"
               "%llu,"
               "%llu,%llu,"
               "%llu,%llu,%llu,"
               "%llu,%llu,%llu\n",
            (unsigned long long)s.relative_us,
            (unsigned long long)s.data_hit,
            (unsigned long long)s.data_miss,
            (unsigned long long)s.delta_hit,
            (unsigned long long)s.delta_miss,
            rate,
            (unsigned long long)s.user_hit,
            (unsigned long long)s.user_miss,
            (unsigned long long)s.user_delta_hit,
            (unsigned long long)s.user_delta_miss,
            user_rate,
            (unsigned long long)s.ops,
            s.lat_avg, s.lat_p50, s.lat_p99, s.lat_p999, s.lat_max,
            (unsigned long long)s.write_ops,
            s.write_lat_avg, s.write_lat_p99,
            (unsigned long long)s.read_errors,
            (unsigned long long)s.write_errors,
            (unsigned long long)s.dropped_requests,
            (unsigned long long)s.warm_block_delta,
            (unsigned long long)s.total_block_delta,
            (unsigned long long)s.pending_compaction_bytes,
            (unsigned long long)s.read_amp_bytes_delta,
            (unsigned long long)s.io_delay_ns_delta,
            (unsigned long long)s.db_mutex_ns_delta,
            (unsigned long long)s.db_condition_wait_ns_delta,
            (unsigned long long)s.get_from_output_files_ns_delta,
            (unsigned long long)s.block_decompress_ns_delta,
            (unsigned long long)s.write_wal_ns_delta,
            (unsigned long long)s.write_delay_ns_delta);
  }
  fclose(f);
  printf("  Wrote %s (%zu snapshots)\n", path.c_str(), snaps.size());
}

inline void WriteEventsCSV(
    const std::string& path,
    const std::vector<CompactionEvent>& events, uint64_t base_ts) {
  FILE* f = fopen(path.c_str(), "w");
  if (!f) { perror("fopen events.csv"); return; }
  fprintf(f,
          "end_relative_us,begin_relative_us,duration_us,"
          "input_level,output_level,"
          "num_input_files,num_output_files,"
          "input_bytes,output_bytes,reason\n");
  for (auto& ev : events) {
    uint64_t dur = ev.end_timestamp_us > ev.begin_timestamp_us
                       ? ev.end_timestamp_us - ev.begin_timestamp_us : 0;
    fprintf(f, "%llu,%llu,%llu,%d,%d,%d,%d,%llu,%llu,%s\n",
            (unsigned long long)(ev.end_timestamp_us - base_ts),
            (unsigned long long)(ev.begin_timestamp_us > base_ts
                                     ? ev.begin_timestamp_us - base_ts : 0),
            (unsigned long long)dur, ev.base_input_level, ev.output_level,
            ev.num_input_files, ev.num_output_files,
            (unsigned long long)ev.total_input_bytes,
            (unsigned long long)ev.total_output_bytes,
            rocksdb::GetCompactionReasonString(ev.reason));
  }
  fclose(f);
  printf("  Wrote %s (%zu events)\n", path.c_str(), events.size());
}
