#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BASELINE_FILE="${ROOT_DIR}/scripts/layer-dependency-baseline.txt"
MODE="check"

if [[ "${1:-}" == "--update-baseline" ]]; then
  MODE="update"
fi

# Store the result in the caller-supplied variable to keep the per-import
# classifiers in this shell. The second argument holds the input.
classify_source_layer() {
  local file="$2"

  if [[ "$file" == rustfs/src/server/* ]] ||
    [[ "$file" == rustfs/src/startup_*.rs ]] ||
    [[ "$file" == rustfs/src/init.rs ]] ||
    [[ "$file" == rustfs/src/main.rs ]] ||
    [[ "$file" == rustfs/src/lib.rs ]] ||
    [[ "$file" == rustfs/src/embedded.rs ]]; then
    printf -v "$1" 'composition'
  elif [[ "$file" == rustfs/src/app/* ]]; then
    printf -v "$1" 'app'
  elif [[ "$file" == rustfs/src/protocols/client.rs ]] || [[ "$file" == rustfs/src/protocols/client/* ]]; then
    printf -v "$1" 'interface'
  elif [[ "$file" == rustfs/src/admin/* ]] || [[ "$file" == rustfs/src/storage/ecfs.rs ]] ||
    [[ "$file" == rustfs/src/storage/legacy_edge/* ]] || [[ "$file" == rustfs/src/storage/s3_api/* ]] ||
    [[ "$file" == rustfs/src/storage/s3_compat/* ]] ||
    [[ "$file" == rustfs/src/vector/protocol/gateway_error_bridge.rs ]]; then
    printf -v "$1" 'interface'
  elif [[ "$file" == rustfs/src/* ]]; then
    printf -v "$1" 'infra'
  else
    printf -v "$1" 'unknown'
  fi
}

classify_target_layer() {
  local path="$2"
  local root="${path%%::*}"
  local storage_path

  case "$root" in
    init | main | lib | embedded | startup_*)
      printf -v "$1" 'composition'
      ;;
    server)
      # Server files are composition roots when they import lower layers, but
      # their exported HTTP contracts belong to the interface boundary.
      printf -v "$1" 'interface'
      ;;
    protocols)
      case "${path#protocols::}" in
        client | client::* | ProtocolStorageClient | ProtocolStorageClient::*) printf -v "$1" 'interface' ;;
        *) printf -v "$1" 'infra' ;;
      esac
      ;;
    app)
      printf -v "$1" 'app'
      ;;
    admin)
      printf -v "$1" 'interface'
      ;;
    vector)
      case "${path#vector::}" in
        protocol::gateway_error_bridge | protocol::gateway_error_bridge::*)
          printf -v "$1" 'interface'
          ;;
        *)
          printf -v "$1" 'infra'
          ;;
      esac
      ;;
    storage)
      storage_path="${path#storage::}"
      if [[ "$storage_path" == "ecfs" ]] || [[ "$storage_path" == ecfs::* ]] ||
        [[ "$storage_path" == "legacy_edge" ]] || [[ "$storage_path" == legacy_edge::* ]] ||
        [[ "$storage_path" == "s3_api" ]] || [[ "$storage_path" == s3_api::* ]] ||
        [[ "$storage_path" == "s3_compat" ]] || [[ "$storage_path" == s3_compat::* ]]; then
        printf -v "$1" 'interface'
      else
        printf -v "$1" 'infra'
      fi
      ;;
    *)
      printf -v "$1" 'infra'
      ;;
  esac
}

layer_rank() {
  case "$2" in
    composition)
      printf -v "$1" '4'
      ;;
    interface)
      printf -v "$1" '3'
      ;;
    app)
      printf -v "$1" '2'
      ;;
    infra)
      printf -v "$1" '1'
      ;;
    *)
      printf -v "$1" '0'
      ;;
  esac
}

is_reverse_dependency() {
  local source_rank target_rank

  layer_rank source_rank "$1"
  layer_rank target_rank "$2"
  (( source_rank < target_rank ))
}

assert_dependency_direction() {
  local expected="$1"
  local source="$2"
  local target="$3"
  local actual='allowed'

  if is_reverse_dependency "$source" "$target"; then
    actual='reverse'
  fi
  if [[ "$actual" != "$expected" ]]; then
    printf 'Layer dependency guard self-test failed: %s -> %s (expected %s, got %s)\n' \
      "$source" "$target" "$expected" "$actual" >&2
    exit 1
  fi
}

run_layer_model_self_tests() {
  local server_source app_source storage_source server_target admin_target app_target storage_target
  local s3_compat_source s3_compat_target probe

  classify_source_layer server_source rustfs/src/server/http.rs
  classify_source_layer app_source rustfs/src/app/bucket_usecase.rs
  classify_source_layer storage_source rustfs/src/storage/rpc/node_service.rs
  classify_target_layer server_target server::http
  classify_target_layer admin_target admin::router
  classify_target_layer app_target app::bucket_usecase
  classify_target_layer storage_target storage::rpc
  # The s3s edge adapters convert wire requests into app types, as ecfs.rs does.
  classify_source_layer s3_compat_source rustfs/src/storage/s3_compat/envelope.rs
  classify_target_layer s3_compat_target storage::s3_compat::envelope

  assert_dependency_direction 'allowed' "$server_source" "$admin_target"
  assert_dependency_direction 'allowed' "$server_source" "$app_target"
  assert_dependency_direction 'allowed' "$server_source" "$storage_target"
  assert_dependency_direction 'reverse' "$app_source" "$server_target"
  assert_dependency_direction 'reverse' "$storage_source" "$server_target"
  assert_dependency_direction 'reverse' "$app_source" "$admin_target"
  assert_dependency_direction 'reverse' "$storage_source" "$admin_target"
  assert_dependency_direction 'allowed' "$s3_compat_source" "$app_target"
  assert_dependency_direction 'reverse' "$app_source" "$s3_compat_target"
  assert_dependency_direction 'reverse' "$storage_source" "$s3_compat_target"

  # A mechanical split moves ecfs.rs code into storage/legacy_edge/ and the
  # usecase files' code into same-named directories; each keeps its layer.
  assert_source_layer 'interface' rustfs/src/storage/ecfs.rs
  assert_source_layer 'interface' rustfs/src/storage/legacy_edge/bucket_core.rs
  assert_source_layer 'interface' rustfs/src/storage/legacy_edge/tests/object_meta.rs
  assert_source_layer 'infra' rustfs/src/storage/legacy_edge.rs
  assert_source_layer 'infra' rustfs/src/storage/legacy_edge_helper.rs
  assert_source_layer 'interface' rustfs/src/protocols/client.rs
  assert_source_layer 'interface' rustfs/src/protocols/client/owned.rs
  assert_source_layer 'interface' rustfs/src/vector/protocol/gateway_error_bridge.rs
  assert_source_layer 'infra' rustfs/src/vector/protocol/mod.rs
  assert_source_layer 'infra' rustfs/src/vector/protocol/gateway.rs
  assert_source_layer 'infra' rustfs/src/vector/protocol/dto.rs
  assert_source_layer 'infra' rustfs/src/vector/engine.rs
  assert_source_layer 'infra' rustfs/src/vector/service.rs
  assert_source_layer 'infra' rustfs/src/vector/pagination.rs
  assert_source_layer 'infra' rustfs/src/vector/lance/mod.rs
  assert_target_layer 'interface' vector::protocol::gateway_error_bridge
  assert_target_layer 'infra' vector::protocol::gateway
  assert_target_layer 'infra' vector::protocol::dto
  assert_target_layer 'infra' vector::engine
  assert_target_layer 'infra' vector::service
  assert_target_layer 'infra' vector::pagination
  assert_target_layer 'infra' vector::lance
  classify_target_layer probe vector::engine
  assert_dependency_direction 'allowed' "$app_source" "$probe"
  classify_target_layer probe vector::protocol::gateway_error_bridge
  assert_dependency_direction 'reverse' "$app_source" "$probe"
  assert_source_layer 'infra' rustfs/src/protocols/client_helper.rs
  assert_target_layer 'interface' protocols::client
  assert_target_layer 'interface' protocols::client::ProtocolStorageClient
  assert_target_layer 'interface' protocols::ProtocolStorageClient
  assert_target_layer 'infra' protocols::client_helper
  classify_source_layer probe rustfs/src/protocols/client/owned.rs
  assert_dependency_direction 'allowed' "$probe" "$app_target"
  classify_target_layer probe protocols::client::ProtocolStorageClient
  assert_dependency_direction 'reverse' "$app_source" "$probe"
  classify_target_layer probe protocols::ProtocolStorageClient
  assert_dependency_direction 'reverse' "$app_source" "$probe"
  assert_source_layer 'app' rustfs/src/app/bucket_usecase/cors.rs
  assert_source_layer 'app' rustfs/src/app/multipart_usecase/complete.rs
  assert_target_layer 'interface' storage::legacy_edge
  assert_target_layer 'interface' storage::legacy_edge::object_meta
  assert_target_layer 'infra' storage::legacy_edge_helper
  classify_source_layer probe rustfs/src/storage/legacy_edge/bucket_core.rs
  assert_dependency_direction 'allowed' "$probe" "$app_target"
  classify_target_layer probe storage::legacy_edge::bucket_core
  assert_dependency_direction 'reverse' "$app_source" "$probe"
  classify_target_layer probe storage::legacy_edge
  assert_dependency_direction 'reverse' "$storage_source" "$probe"
  assert_dedicated_test_file 'yes' rustfs/src/app/lifecycle_transition_api_test.rs
  assert_dedicated_test_file 'yes' rustfs/src/app/lifecycle_transition_api_test/put.rs
  assert_dedicated_test_file 'yes' rustfs/src/app/vector_access_tests.rs
  assert_dedicated_test_file 'yes' rustfs/src/app/vector_usecase/tests.rs
  assert_dedicated_test_file 'yes' rustfs/src/vector/lance/golden_corpus_tests.rs
  assert_dedicated_test_file 'yes' rustfs/src/vector/lance/schema_index_tests.rs
  assert_dedicated_test_file 'yes' rustfs/src/vector/pagination/tests.rs
  assert_dedicated_test_file 'yes' rustfs/src/vector/protocol_access_tests.rs
  assert_dedicated_test_file 'no' rustfs/src/app/lifecycle_transition_api_test_support.rs
  assert_dedicated_test_file 'no' rustfs/src/app/lifecycle_transition_api.rs
  assert_dedicated_test_file 'no' rustfs/src/app/bucket_usecase/cors.rs
  assert_dedicated_test_file 'no' rustfs/src/storage/legacy_edge/bucket_core.rs
  run_inline_crate_path_self_tests
}

assert_source_layer() {
  local expected="$1" file="$2" actual

  classify_source_layer actual "$file"
  if [[ "$actual" != "$expected" ]]; then
    printf 'Layer dependency guard self-test failed: %s classified as %s (expected %s)\n' "$file" "$actual" "$expected" >&2
    exit 1
  fi
}

assert_target_layer() {
  local expected="$1" path="$2" actual

  classify_target_layer actual "$path"
  if [[ "$actual" != "$expected" ]]; then
    printf 'Layer dependency guard self-test failed: crate::%s classified as %s (expected %s)\n' "$path" "$actual" "$expected" >&2
    exit 1
  fi
}

assert_dedicated_test_file() {
  local expected="$1" file="$2" actual='no'

  if is_dedicated_test_file "$file"; then
    actual='yes'
  fi
  if [[ "$actual" != "$expected" ]]; then
    printf 'Layer dependency guard self-test failed: %s dedicated test file = %s (expected %s)\n' "$file" "$actual" "$expected" >&2
    exit 1
  fi
}

# The guard is file-scoped: dedicated test modules are excluded, while inline
# #[cfg(test)] imports remain subject to the source file's layer. Production
# inline `crate::<module>::...` path scanning strips comments, string literals,
# and unconditional `#[cfg(test)]` items. The lifecycle_transition_api_test/
# directory is where a mechanical split of lifecycle_transition_api_test.rs
# moves its tests (rustfs/backlog#2765).
is_dedicated_test_file() {
  local file="$1"

  [[ "$file" == *_test.rs ]] || [[ "$file" == *_tests.rs ]] ||
    [[ "$file" == */tests.rs ]] || [[ "$file" == */tests/* ]] ||
    [[ "$file" == rustfs/src/app/lifecycle_transition_api_test/* ]]
}

list_rust_sources() {
  if command -v rg >/dev/null 2>&1; then
    (cd "$ROOT_DIR" && rg --files -g '*.rs' rustfs/src | LC_ALL=C sort)
  else
    (cd "$ROOT_DIR" && find rustfs/src -type f -name '*.rs' | sed 's#^\./##' | LC_ALL=C sort)
  fi
}

emit_crate_use_paths() {
  local -a files=()
  local file
  while IFS= read -r file; do
    if is_dedicated_test_file "$file"; then
      continue
    fi
    files+=("$file")
  done < <(list_rust_sources)

  if (( ${#files[@]} > 0 )); then
    (cd "$ROOT_DIR" && perl -0777 -ne '
      use strict;
      use warnings;
      while (/\buse\s+crate::(.*?);/sg) {
        my $tree = $1;
        my $line = (substr($_, 0, $-[0]) =~ tr/\n//) + 1;
        # Keep one prefix per open group. An alias belongs to the current
        # leaf, so it cannot swallow later siblings in a nested group.
        my @prefixes = ("");
        while ($tree =~ /([^,{}]*)([,{}]|\z)/g) {
          my ($part, $delimiter) = ($1, $2);
          $part =~ s/\s+as\s+.*//s;
          $part =~ s/\s+//g;
          if ($delimiter eq "{") {
            push @prefixes, $prefixes[-1] . $part;
            next;
          }
          if (length $part) {
            my $path = $prefixes[-1] . $part;
            $path =~ s/::(?:self|\*)\z//;
            print "$ARGV:$line:$path\n" if length $path;
          }
          pop @prefixes if $delimiter eq "}" && @prefixes > 1;
        }
      }
    ' "${files[@]}")
  fi
}

extract_inline_crate_paths() {
  perl - "$@" <<'PERL'
use strict;
use warnings;

sub is_test_cfg {
    my ($cond) = @_;
    $cond =~ s/^\s+|\s+$//g;
    return 1 if $cond eq 'test';
    if ($cond =~ /^all\s*\(([\s\S]*)\)$/) {
        my $inner = $1;
        my ($depth, $part) = (0, '');
        my @parts;
        for my $ch (split //, $inner) {
            if ($ch eq '(') {
                $depth++;
                $part .= $ch;
            } elsif ($ch eq ')') {
                $depth--;
                $part .= $ch;
            } elsif ($ch eq ',' && $depth == 0) {
                $part =~ s/^\s+|\s+$//g;
                push @parts, $part;
                $part = '';
            } else {
                $part .= $ch;
            }
        }
        $part =~ s/^\s+|\s+$//g;
        push @parts, $part if length $part;
        return 1 if grep { $_ eq 'test' } @parts;
    }
    return 0;
}

sub strip_comments_and_strings {
    my ($src) = @_;
    $src =~ s{
        //[^\n]*
      | /\*[\s\S]*?\*/
      | (?:br|rb|cr|rc|r)(\#*)"[\s\S]*?"\1
      | (?:b|c)?"(?:\\[\s\S]|[^"\\])*"
      | ('[A-Za-z_][A-Za-z0-9_]*)(?!')
      | b?'(?:\\[^'\n]+|[^'\\\n])'
    }{
        if (defined $2) {
            $2;
        } else {
            my $matched = $&;
            $matched =~ s/[^\n]/ /g;
            $matched;
        }
    }gex;
    return $src;
}

sub strip_cfg_test_items {
    my ($src) = @_;
    my $len = length($src);
    my $pos = 0;
    my $out = '';
    while ($pos < $len) {
        pos($src) = $pos;
        if ($src !~ /\#\s*\[\s*cfg\s*\(([^)\]]*(?:\([^)\]]*\)[^)\]]*)*)\)\s*\]/g) {
            $out .= substr($src, $pos);
            last;
        }
        my ($m_start, $m_end, $cond) = ($-[0], $+[0], $1);
        if (!is_test_cfg($cond)) {
            $out .= substr($src, $pos, $m_end - $pos);
            $pos = $m_end;
            next;
        }
        $out .= substr($src, $pos, $m_start - $pos);
        my $attr = substr($src, $m_start, $m_end - $m_start);
        $attr =~ s/[^\n]/ /g;
        $out .= $attr;
        my $j = $m_end;
        while ($j < $len) {
            while ($j < $len && substr($src, $j, 1) =~ /\s/) {
                my $ws = substr($src, $j, 1);
                $out .= ($ws eq "\n" ? "\n" : ' ');
                $j++;
            }
            if ($j + 1 < $len && substr($src, $j, 2) eq '#[') {
                my $b_depth = 0;
                while ($j < $len) {
                    my $c = substr($src, $j, 1);
                    $out .= ($c eq "\n" ? "\n" : ' ');
                    $j++;
                    if ($c eq '[') {
                        $b_depth++;
                    } elsif ($c eq ']') {
                        $b_depth--;
                        last if $b_depth <= 0;
                    }
                }
                next;
            }
            last;
        }
        my ($p_d, $b_d, $c_d, $saw_brace) = (0, 0, 0, 0);
        while ($j < $len) {
            my $c = substr($src, $j, 1);
            $out .= ($c eq "\n" ? "\n" : ' ');
            $j++;
            if ($c eq '(') {
                $p_d++;
            } elsif ($c eq ')') {
                $p_d-- if $p_d > 0;
            } elsif ($c eq '[') {
                $b_d++;
            } elsif ($c eq ']') {
                $b_d-- if $b_d > 0;
            } elsif ($c eq '{') {
                $c_d++;
                $saw_brace = 1;
            } elsif ($c eq '}') {
                $c_d--;
                last if $saw_brace && $c_d <= 0 && $p_d == 0 && $b_d == 0;
            } elsif (($c eq ';' || $c eq ',') && !$saw_brace && $c_d == 0 && $p_d == 0 && $b_d == 0) {
                last;
            }
        }
        $pos = $j;
    }
    return $out;
}

for my $file (@ARGV) {
    open my $fh, '<', $file or die "failed to read $file: $!";
    my $raw = do { local $/; <$fh> };
    close $fh;

    my $clean = strip_comments_and_strings($raw);
    my $prod  = strip_cfg_test_items($clean);
    $prod =~ s{\buse\s+crate::[^;]*;}{
        my $u = $&;
        $u =~ s/[^\n]/ /g;
        $u;
    }sge;

    while ($prod =~ /(?<![A-Za-z0-9_:])crate::([A-Za-z_][A-Za-z0-9_]*(?:::[A-Za-z_][A-Za-z0-9_]*)*)/g) {
        my $symbol = $1;
        my $line = (substr($prod, 0, $-[0]) =~ tr/\n//) + 1;
        print "$file:$line:$symbol\n";
    }
}
PERL
}

emit_crate_inline_paths() {
  local -a files=()
  local file
  while IFS= read -r file; do
    if is_dedicated_test_file "$file"; then
      continue
    fi
    files+=("$file")
  done < <(list_rust_sources)

  if (( ${#files[@]} > 0 )); then
    (cd "$ROOT_DIR" && extract_inline_crate_paths "${files[@]}")
  fi
}

run_inline_crate_path_self_tests() {
  local probe_dir probe_file output app_layer target_layer probe
  probe_dir="$(mktemp -d)"
  probe_file="${probe_dir}/probe.rs"
  cat >"$probe_file" <<'EOF'
use crate::startup_services::ImportedOnly;
// crate::startup_services::CommentIgnored
const LITERAL: &str = "crate::startup_services::StringIgnored";
const RAW_LITERAL: &str = r#"crate::startup_background::RawStringIgnored"#;

struct Holder<'a> {
    #[cfg(test)]
    test_only_field: &'a crate::startup_services::TestFieldIgnored,
    live_ref: &'a crate::startup_services::ManagedLanceObjects,
}

fn call_inline<'a>(_input: &'a str) {
    let _ = crate::startup_background::background_node_admission();
    let _ = crate::table_catalog::Namespace::parse("indexes");
}

#[cfg(any(target_os = "linux", test))]
fn linux_prod_item() {
    let _ = crate::server::http::active_requests();
}

#[cfg(test)]
fn unit_test_helper() {
    let _ = crate::startup_services::TestHelperIgnored::run();
}

#[cfg(all(test, unix))]
mod unix_tests {
    pub(super) fn helper() {
        let _ = crate::startup_background::UnixTestIgnored::run();
    }
}
EOF
  output="$(extract_inline_crate_paths "$probe_file")"
  rm -rf "$probe_dir"

  for expected in \
    "startup_services::ManagedLanceObjects" \
    "startup_background::background_node_admission" \
    "table_catalog::Namespace::parse" \
    "server::http::active_requests"
  do
    if ! grep -Fq ":${expected}" <<<"$output"; then
      printf 'Layer dependency guard inline self-test failed: missing %s in:\n%s\n' "$expected" "$output" >&2
      exit 1
    fi
  done

  for forbidden in \
    "ImportedOnly" \
    "CommentIgnored" \
    "StringIgnored" \
    "RawStringIgnored" \
    "TestFieldIgnored" \
    "TestHelperIgnored" \
    "UnixTestIgnored"
  do
    if grep -Fq "$forbidden" <<<"$output"; then
      printf 'Layer dependency guard inline self-test failed: unexpectedly matched %s in:\n%s\n' "$forbidden" "$output" >&2
      exit 1
    fi
  done

  classify_source_layer app_layer rustfs/src/app/vector_usecase/dataset.rs
  classify_target_layer target_layer startup_services::ManagedLanceObjects
  assert_dependency_direction 'reverse' "$app_layer" "$target_layer"
  classify_target_layer probe startup_background::background_node_admission
  assert_dependency_direction 'reverse' "$app_layer" "$probe"
  classify_target_layer probe table_catalog::Namespace::parse
  assert_dependency_direction 'allowed' "$app_layer" "$probe"
}

write_baseline_file() {
  local entries="$1"

  cat >"$BASELINE_FILE" <<'EOF'
# Layer dependency baseline for the rustfs binary crate.
#
# RATCHET RULE (backlog#1834): this file only shrinks. A PR may delete lines
# (after migrating the violation) via --update-baseline; a PR that ADDS a line
# is baselining a brand-new layering violation and must carry an explicit
# exemption rationale in its description — the baseline is a migration ledger,
# not an amnesty list.
#
# The guard models production imports as:
#   composition -> interface -> app -> infra
#
# Canonical dependency entry:
#   dep|source_file|source_layer->target_layer|crate::imported_symbol
#
# Canonical conceptual cycle entry:
#   cycle|left_layer<->right_layer
EOF
  cat "$entries" >>"$BASELINE_FILE"
}

run_layer_model_self_tests

normalize_baseline_file() {
  local input="$1"
  local output="$2"
  local line status first second third

  : >"$output"

  while IFS= read -r line; do
    [[ -z "$line" ]] && continue
    [[ "$line" == \#* ]] && continue

    IFS='|' read -r status first second third _ <<<"$line"
    case "$status" in
      dep)
        if [[ -n "$first" ]] && [[ -n "$second" ]] && [[ -n "$third" ]]; then
          printf 'dep|%s|%s|%s\n' "$first" "$second" "$third" >>"$output"
        fi
        ;;
      cycle)
        if [[ -n "$first" ]]; then
          printf 'cycle|%s\n' "$first" >>"$output"
        fi
        ;;
      accepted | todo)
        if [[ "$first" == "cycle" ]] && [[ -n "$second" ]]; then
          printf 'cycle|%s\n' "$second" >>"$output"
        elif [[ -n "$first" ]] && [[ -n "$second" ]] && [[ -n "$third" ]]; then
          printf 'dep|%s|%s|%s\n' "$first" "$second" "$third" >>"$output"
        fi
        ;;
    esac
  done <"$input"

  sort -u -o "$output" "$output"
}

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

# --- Cross-crate Rust source include guard (rustfs/backlog#1884) ---
#
# `use`-based layer checks cannot see `include_str!`/`include!` edges, and a
# crate that includes another crate's `.rs` source couples itself to that
# crate's file layout — a contract crate reverse-including an implementation
# or binary crate was exactly the unguarded edge found in backlog#1884. Rule:
# an `include_str!`/`include!` whose target is a `.rs` file must not resolve
# outside the including crate's own directory. Same-crate source includes
# (self-asserting tripwires) stay allowed; non-`.rs` targets (protos, fixtures)
# and `OUT_DIR` includes of generated code are out of scope.
INCLUDE_GUARD="${TMP_DIR}/include_guard.pl"
cat >"$INCLUDE_GUARD" <<'PERL'
use strict;
use warnings;
use File::Basename qw(dirname);
use File::Find qw(find);

my ($root, @dirs) = @ARGV;
my @files;
find(
    sub { push @files, $File::Find::name if -f && /\.rs$/ && $File::Find::name !~ m{/target/} },
    map { "$root/$_" } @dirs
);

sub normalize {
    my @parts;
    for my $part (split m{/+}, $_[0]) {
        next if $part eq '' || $part eq '.';
        if ($part eq '..') { pop @parts } else { push @parts, $part }
    }
    return '/' . join('/', @parts);
}

my @violations;
for my $file (sort @files) {
    open my $fh, '<', $file or next;
    my $src = do { local $/; <$fh> };
    close $fh;

    my $dir   = dirname($file);
    my $crate = $dir;
    $crate = dirname($crate) while $crate ne $root && $crate ne '/' && !-f "$crate/Cargo.toml";
    next if $crate eq $root || $crate eq '/';

    while (
        $src =~ /include(?:_str)?!\s*\(\s*(?:concat!\s*\(\s*env!\s*\(\s*"CARGO_MANIFEST_DIR"\s*\)\s*,\s*"([^"]+)"|"([^"]+)")/gs
    ) {
        my ($manifest_rel, $file_rel) = ($1, $2);
        my $target = defined $manifest_rel ? "$crate$manifest_rel" : "$dir/$file_rel";
        next unless $target =~ /\.rs$/;
        my $resolved     = normalize($target);
        my $crate_prefix = normalize($crate) . '/';
        if (index($resolved, $crate_prefix) != 0) {
            push @violations, "$file includes $resolved outside its crate " . normalize($crate);
        }
    }
}
print "$_\n" for @violations;
exit(@violations ? 1 : 0);
PERL

# Self-test: a fixture workspace with one escaping file-relative include, one
# escaping CARGO_MANIFEST_DIR include, and several allowed forms.
FIXTURE_ROOT="${TMP_DIR}/include_fixture"
mkdir -p "$FIXTURE_ROOT/crates/a/src" "$FIXTURE_ROOT/crates/a/tests" "$FIXTURE_ROOT/crates/b/src"
touch "$FIXTURE_ROOT/crates/a/Cargo.toml" "$FIXTURE_ROOT/crates/b/Cargo.toml"
cat >"$FIXTURE_ROOT/crates/a/src/lib.rs" <<'EOF'
const ESCAPE_RELATIVE: &str = include_str!("../../b/src/lib.rs");
const ESCAPE_MANIFEST: &str = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../b/src/other.rs"));
const SAME_CRATE: &str = include_str!("sibling.rs");
const SAME_CRATE_MANIFEST: &str = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/src/sibling.rs"));
const NON_RUST: &str = include_str!("../../b/src/schema.proto");
EOF
cat >"$FIXTURE_ROOT/crates/a/tests/contract.rs" <<'EOF'
const OWN_SRC: &str = include_str!("../src/lib.rs");
EOF
INCLUDE_SELF_TEST_OUTPUT="$(perl "$INCLUDE_GUARD" "$FIXTURE_ROOT" crates 2>&1 || true)"
if [[ "$(printf '%s\n' "$INCLUDE_SELF_TEST_OUTPUT" | grep -c 'outside its crate')" != "2" ]] ||
  ! grep -q 'crates/b/src/lib.rs' <<<"$INCLUDE_SELF_TEST_OUTPUT" ||
  ! grep -q 'crates/b/src/other.rs' <<<"$INCLUDE_SELF_TEST_OUTPUT"; then
  echo "Cross-crate include guard self-test failed; expected exactly the two escaping fixtures to be flagged:" >&2
  printf '%s\n' "$INCLUDE_SELF_TEST_OUTPUT" >&2
  exit 1
fi

if ! INCLUDE_VIOLATIONS="$(perl "$INCLUDE_GUARD" "$ROOT_DIR" crates rustfs 2>&1)"; then
  echo "Cross-crate include guard failed: a Rust source include escapes its crate directory."
  echo "Move the assertion into the crate that owns the included file (or assert the compiled artifact) instead of reading another crate's source."
  printf '%s\n' "$INCLUDE_VIOLATIONS"
  exit 1
fi

VIOLATIONS_RAW="${TMP_DIR}/violations_raw.txt"
EDGES_RAW="${TMP_DIR}/edges_raw.txt"
CURRENT_BASELINE="${TMP_DIR}/current_baseline.txt"

: >"$VIOLATIONS_RAW"
: >"$EDGES_RAW"

# Complete both scanners before evaluating the guard so a failed scanner
# cannot look like an empty list of imports.
emit_crate_use_paths >"${TMP_DIR}/imports.txt"
emit_crate_inline_paths >>"${TMP_DIR}/imports.txt"
record_dependencies() {
  local file rest line import_path source_layer target_layer
  while IFS= read -r line; do
    file="${line%%:*}"
    rest="${line#*:}"
    import_path="${rest#*:}"

    [[ -z "$import_path" ]] && continue

    classify_source_layer source_layer "$file"
    if [[ "$source_layer" == "unknown" ]]; then
      continue
    fi

    classify_target_layer target_layer "$import_path"
    if [[ "$target_layer" == "unknown" ]]; then
      continue
    fi

    if [[ "$source_layer" != "$target_layer" ]]; then
      printf '%s->%s\n' "$source_layer" "$target_layer" >>"$EDGES_RAW"
    fi

    if is_reverse_dependency "$source_layer" "$target_layer"; then
      printf 'dep|%s|%s->%s|crate::%s\n' "$file" "$source_layer" "$target_layer" "$import_path" >>"$VIOLATIONS_RAW"
    fi
  done
}
record_dependencies <"${TMP_DIR}/imports.txt"

sort -u "$VIOLATIONS_RAW" >"${TMP_DIR}/violations_sorted.txt"

# With unique edges in order, the second half of each cycle names the
# lexically earlier endpoint on the right.
sort -u "$EDGES_RAW" | awk -F'->' '
  ($2, $1) in seen { print "cycle|" $2 "<->" $1 }
  { seen[$1, $2] = 1 }
' >"${TMP_DIR}/cycles_sorted.txt"

cat "${TMP_DIR}/violations_sorted.txt" "${TMP_DIR}/cycles_sorted.txt" | sort -u >"$CURRENT_BASELINE"

if [[ "$MODE" == "update" ]]; then
  write_baseline_file "$CURRENT_BASELINE"
  echo "Updated baseline: $BASELINE_FILE"
  exit 0
fi

if [[ ! -f "$BASELINE_FILE" ]]; then
  echo "Baseline file missing: $BASELINE_FILE"
  echo "Run: scripts/check_layer_dependencies.sh --update-baseline"
  exit 1
fi

normalize_baseline_file "$BASELINE_FILE" "${TMP_DIR}/baseline_sorted.txt"

NEW_ITEMS="${TMP_DIR}/new_items.txt"
comm -13 "${TMP_DIR}/baseline_sorted.txt" "$CURRENT_BASELINE" >"$NEW_ITEMS"

STALE_ITEMS="${TMP_DIR}/stale_items.txt"
comm -23 "${TMP_DIR}/baseline_sorted.txt" "$CURRENT_BASELINE" >"$STALE_ITEMS"

if [[ -s "$NEW_ITEMS" ]]; then
  echo "Layer dependency guard failed: new reverse dependencies or cycles detected"
  echo "Fix the layering instead of baselining it. The baseline is a shrink-only migration ledger (backlog#1834):"
  echo "re-running with --update-baseline to ADD these entries requires an explicit exemption rationale in the PR description."
  cat "$NEW_ITEMS"
  exit 1
fi

if [[ -s "$STALE_ITEMS" ]]; then
  echo "Layer dependency guard failed: stale baseline entries detected"
  cat "$STALE_ITEMS"
  exit 1
fi

echo "Layer dependency guard passed (no new reverse dependencies/cycles)."
