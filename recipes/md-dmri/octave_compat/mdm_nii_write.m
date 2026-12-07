function nii_fn = mdm_nii_write(I, nii_fn, varargin)
% function nii_fn = mdm_nii_write(I, nii_fn, h, is_colour)
%
% Modified by NeuroContainers (2026-12-07) to wrap upstream mdm/mdm_nii_write.m
% (installed as mdm_nii_write_upstream.m) with safe, checked .nii.gz compression:
% - Escapes filenames with POSIX single quotes and passes "--" to pigz/gzip.
% - Writes compressed output to a temporary sibling file and atomically renames
%   only after compression succeeds.
% - Checks compressor and rename exit statuses and raises an error on failure.

if (~ischar(nii_fn) || isempty(nii_fn))
    error('mdm_nii_write: nii_fn must be a non-empty character vector');
end

ext = lower(nii_fn(max(1, end - 3):end));
if (~strcmp(ext, 'i.gz'))
    nii_fn = mdm_nii_write_upstream(I, nii_fn, varargin{:});
    return;
end

[folder_gz, base_name, inner_ext] = fileparts(nii_fn(1:end - 3));
if (isempty(folder_gz))
    folder_gz = pwd();
end
msf_mkdir(folder_gz);

tmp_dir = msf_tmp_path(1);
tmp_nii = fullfile(tmp_dir, [base_name inner_ext]);
tmp_gz = '';

unwind_protect
    mdm_nii_write_upstream(I, tmp_nii, varargin{:});

    if (msf_system('pigz') == 0)
        app = 'pigz';
    else
        app = 'gzip';
    end

    tmp_gz = fullfile(folder_gz, sprintf('.%s.%d.%06d.tmp.gz', ...
        [base_name inner_ext], getpid(), floor(rand() * 1e6)));

    q_in = shell_quote(tmp_nii);
    q_tmp_gz = shell_quote(tmp_gz);
    q_out = shell_quote(nii_fn);

    [status, result] = system(sprintf('%s -c -- %s > %s', app, q_in, q_tmp_gz));
    if (status ~= 0)
        error('mdm_nii_write: %s failed while writing %s: %s', app, nii_fn, strtrim(result));
    end

    [mv_status, mv_result] = system(sprintf('mv -f -- %s %s', q_tmp_gz, q_out));
    if (mv_status ~= 0)
        error('mdm_nii_write: failed to move compressed output to %s: %s', ...
            nii_fn, strtrim(mv_result));
    end
    tmp_gz = '';
unwind_protect_cleanup
    if (~isempty(tmp_gz) && exist(tmp_gz, 'file'))
        delete(tmp_gz);
    end
    if (exist(tmp_dir, 'dir'))
        rmdir(tmp_dir, 's');
    end
end_unwind_protect
end

function q = shell_quote(s)
sq = char(39);
q = [sq strrep(s, sq, [sq '\' sq sq]) sq];
end
