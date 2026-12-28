# shellcheck shell=bash
# bashkit's curl passes over flags written together, such as `-fsSL`: each is given apart.
curl() {
  local given=() value='' flag rest
  for flag; do
    if [ -n "$value" ]; then
      given+=("$flag") value=''
      continue
    fi
    case $flag in
    --request | --header | --data | --data-raw | --data-binary | --data-urlencode | --output | --user | \
      --user-agent | --referer | --max-time | --connect-timeout | --form | --write-out)
      given+=("$flag") value=1
      ;;
    -[!-]*)
      rest=${flag#-}
      while [ -n "$rest" ]; do
        flag=${rest:0:1} rest=${rest:1}
        given+=("-$flag")
        case $flag in
        [XHdouAemFw])
          if [ -n "$rest" ]; then given+=("$rest"); else value=1; fi
          break
          ;;
        esac
      done
      ;;
    *) given+=("$flag") ;;
    esac
  done
  command curl "${given[@]}"
}
# wget over that curl, which follows redirects and asks for each.
wget() {
  local given=(-sSfL) out='' url='' flag rest value
  while [ $# -gt 0 ]; do
    flag=$1 rest='' value=''
    shift
    case $flag in
    --*=*) value=${flag#*=} flag=${flag%%=*} ;;
    --output-document | --header | --post-data | --user-agent | --timeout | --tries) value=${1:-} && shift ;;
    -[!-]?*) rest=${flag:2} flag=${flag:0:2} ;;
    esac
    case $flag in
    -[OUTt]) if [ -n "$rest" ]; then value=$rest rest=''; else value=${1:-} && shift; fi ;;
    esac
    [ -z "$rest" ] || set -- "-$rest" "$@"
    case $flag in
    -O | --output-document) out=$value ;;
    -U | --user-agent) given+=(-A "$value") ;;
    --header) given+=(-H "$value") ;;
    --post-data) given+=(-d "$value") ;;
    -q | -n | -v | -c | -T | -t | --quiet | --no-verbose | --timeout | --tries | --no-check-certificate) ;;
    -*)
      echo "wget: this shell's wget has no $flag" >&2
      return 2
      ;;
    *) url=$flag ;;
    esac
  done
  if [ -z "$url" ]; then
    echo 'wget: missing URL' >&2
    return 1
  fi
  if [ -z "$out" ]; then
    out=${url%%[?#]*} out=${out##*/}
    [[ $url == *://*/* ]] || out=''
  fi
  if [ "$out" != - ]; then given+=(-o "${out:-index.html}"); fi
  curl "${given[@]}" "$url"
}
