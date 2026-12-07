function tmp_path = msf_tmp_path(do_mkdir)
% function tmp_path = msf_tmp_path(do_mkdir)
%
% Modified by NeuroContainers (2026-12-07) to replace upstream msf/msf_tmp_path.m
% for GNU Octave and multi-user container environments:
% - Avoids java.util.UUID.randomUUID (unavailable in headless Octave).
% - Creates private directories directly under tempdir without a shared /tmp/mdm
%   parent that would block other UIDs on shared Apptainer /tmp binds.
% - Uses mktemp -d for atomic directory creation when do_mkdir is true.

if (nargin < 1), do_mkdir = 1; end

tmp_root = tempdir();
while (numel(tmp_root) > 1 && tmp_root(end) == filesep())
    tmp_root = tmp_root(1:end-1);
end

if (do_mkdir)
    template = fullfile(tmp_root, 'mdm_XXXXXXXXXX');
    sq = char(39);
    q_template = [sq strrep(template, sq, [sq '\' sq sq]) sq];
    [status, out] = system(['mktemp -d -- ' q_template]);
    if (status ~= 0)
        error('msf_tmp_path: failed to create temporary directory under %s: %s', ...
            tmp_root, strtrim(out));
    end
    tmp_path = strtrim(out);
else
    tmp_path = tempname(tmp_root, 'mdm_');
end
end
