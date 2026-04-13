using FluentValidation;
using MediatR;
using Microsoft.Extensions.DependencyInjection;
using MortgageFraud.Application.Behaviours;
using MortgageFraud.Application.FraudRules;
using MortgageFraud.Application.FraudRules.Rules;
using MortgageFraud.Application.Scoring;

namespace MortgageFraud.Application;

public static class DependencyInjection
{
    public static IServiceCollection AddApplication(this IServiceCollection services)
    {
        var assembly = typeof(DependencyInjection).Assembly;

        services.AddMediatR(cfg =>
        {
            cfg.RegisterServicesFromAssembly(assembly);
            cfg.AddBehavior(typeof(IPipelineBehavior<,>), typeof(LoggingBehaviour<,>));
            cfg.AddBehavior(typeof(IPipelineBehavior<,>), typeof(ValidationBehaviour<,>));
        });

        services.AddValidatorsFromAssembly(assembly);

        // Register fraud rules — order matters for deterministic evaluation
        services.AddScoped<IFraudRule, VelocityCheckRule>();
        services.AddScoped<IFraudRule, DuplicateSSNCheckRule>();
        services.AddScoped<IFraudRule, GeoAnomalyCheckRule>();
        services.AddScoped<IFraudRule, IncomeAnomalyCheckRule>();

        services.AddScoped<IRealTimeFraudRulesEngine, RealTimeFraudRulesEngine>();
        services.AddScoped<ICombinedRiskScorer, CombinedRiskScorer>();

        return services;
    }
}
