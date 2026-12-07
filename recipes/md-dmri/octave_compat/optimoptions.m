function opts = optimoptions(solver, varargin)
% Added by NeuroContainers (2026-12-07) for GNU Octave compatibility with
% md-dmri: maps MATLAB optimoptions() calls to Octave's optimset() structure.

if (nargin < 1)
    opts = optimset();
    return;
end

solver_name = '';
if (isstruct(solver))
    opts = solver;
else
    opts = optimset();
    if (ischar(solver))
        solver_name = lower(strtrim(solver));
    end
end

if (mod(numel(varargin), 2) ~= 0)
    error('optimoptions: name-value arguments must come in pairs');
end

is_lsq = any(strcmp(solver_name, {'lsqcurvefit', 'lsqnonlin'}));

key_map = struct( ...
    'display', 'Display', ...
    'maxfunevals', 'MaxFunEvals', ...
    'maxfunctionevaluations', 'MaxFunEvals', ...
    'maxiter', 'MaxIter', ...
    'maxiterations', 'MaxIter', ...
    'tolfun', 'TolFun', ...
    'functiontolerance', 'TolFun', ...
    'tolx', 'TolX', ...
    'steptolerance', 'TolX', ...
    'optimalitytolerance', 'TolFun', ...
    'finitedifferencestepsize', 'FinDiffRelStep', ...
    'typicalx', 'TypicalX', ...
    'jacobian', 'Jacobian' ...
);

for k = 1:2:numel(varargin)
    raw_name = lower(strtrim(char(varargin{k})));
    val = varargin{k + 1};

    if (strcmp(raw_name, 'specifyobjectivegradient'))
        if (islogical(val) || isnumeric(val))
            if (val), val = 'on'; else, val = 'off'; end
        end
        if (is_lsq)
            opts = optimset(opts, 'Jacobian', val);
        else
            opts = optimset(opts, 'GradObj', val);
        end
    elseif (strcmp(raw_name, 'jacobian'))
        if (islogical(val) || isnumeric(val))
            if (val), val = 'on'; else, val = 'off'; end
        end
        opts = optimset(opts, 'Jacobian', val);
    elseif (isfield(key_map, raw_name))
        % Note: octave-optim's lsqcurvefit accepts optimset structs but uses
        % MaxIter rather than MaxFunEvals; upstream *_opt.m sets MaxFunEvals.
        opts = optimset(opts, key_map.(raw_name), val);
    elseif (strcmp(raw_name, 'algorithm'))
        % MATLAB-specific solver algorithm selector has no Octave optimset equivalent.
    else
        warning('md-dmri:optimoptions:unsupported', ...
            'optimoptions: ignoring unsupported option "%s" for GNU Octave', ...
            char(varargin{k}));
    end
end
end
