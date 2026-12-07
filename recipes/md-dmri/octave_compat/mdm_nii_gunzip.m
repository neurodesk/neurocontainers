function [nii_fn, tmp_path, tmp_fn] = mdm_nii_gunzip(nii_fn, h_only)
% function [nii_fn, tmp_path, tmp_fn] = mdm_nii_gunzip(nii_fn, h_only)
%
% Modified by NeuroContainers (2026-12-07) to replace upstream mdm/mdm_nii_gunzip.m
% for GNU Octave and container environments:
% - Uses POSIX single-quote escaping and "--" option termination for gzip/pigz.
% - Expands "~/" only at the start of a path when HOME is set.
% - Checks decompression exit status and cleans up temp directories on error.

if (nargin < 2), h_only = 0; end

ext = nii_fn(max(1, end - 3):end);

switch (lower(ext))
    case 'i.gz'
        [tmp_path, tmp_fn] = do_gunzip(nii_fn, h_only);
        nii_fn = tmp_fn;

    case '.nii'
        if (exist(nii_fn, 'file'))
            tmp_path = [];
            tmp_fn = [];
        else
            [nii_fn, tmp_path, tmp_fn] = mdm_nii_gunzip([nii_fn '.gz'], h_only);
        end

    otherwise
        error('Unknown file extension: %s', ext);
end

    function [tp, tf] = do_gunzip(in_fn, header_only)
        if (strncmp(in_fn, '~/', 2))
            home_dir = getenv('HOME');
            if (~isempty(home_dir))
                in_fn = fullfile(home_dir, in_fn(3:end));
            end
        end

        assert(exist(in_fn, 'file') > 0, ['file not found: ' in_fn]);

        tp = msf_tmp_path(1);
        [~, name] = fileparts(in_fn);
        tf = fullfile(tp, name);

        q_in = shell_quote(in_fn);
        q_out = shell_quote(tf);

        try
            if (header_only)
                cmd = sprintf('gzip -cd -- %s 2>/dev/null | dd ibs=1024 count=1 status=none > %s', ...
                    q_in, q_out);
                [status, result] = system(cmd);
                if (status ~= 0 || ~exist(tf, 'file'))
                    error('could not read nii.gz header (%s): %s', in_fn, strtrim(result));
                end
                st = stat(tf);
                if (isempty(st) || st.size < 348)
                    error('could not read complete NIfTI header from %s', in_fn);
                end
            else
                if (msf_system('pigz') == 0)
                    app = 'pigz';
                else
                    app = 'gzip';
                end
                cmd = sprintf('%s -cd -- %s > %s', app, q_in, q_out);
                [status, result] = system(cmd);
                if (status ~= 0)
                    error('could not unzip nii.gz file (%s): %s', in_fn, strtrim(result));
                end
            end
        catch err
            if (exist(tp, 'dir'))
                rmdir(tp, 's');
            end
            rethrow(err);
        end
    end
end

function q = shell_quote(s)
sq = char(39);
q = [sq strrep(s, sq, [sq '\' sq sq]) sq];
end
